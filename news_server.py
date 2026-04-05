"""
Modine Live Intelligence — News Fetch + Quotes Backend
Deployed on Render for permanent 24/7 live price access.
"""

import asyncio
import json
import os
import time
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
import httpx

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── Quotes endpoint ──────────────────────────────────────────────────────────

@app.get("/api/quotes")
async def get_quotes(symbols: str = "MOD,VRT,TT,CARR,JCI,NVT,LII"):
    tickers = [s.strip() for s in symbols.split(',')]
    results = {}
    async with httpx.AsyncClient(timeout=8.0) as client:
        async def fetch_one(sym):
            try:
                url = f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}?interval=1d&range=1d"
                resp = await client.get(url, headers={"User-Agent": "Mozilla/5.0"})
                if resp.status_code != 200:
                    return
                data = resp.json()
                meta = data["chart"]["result"][0]["meta"]
                prev = meta.get("previousClose") or meta.get("chartPreviousClose", 0)
                price = meta.get("regularMarketPrice", 0)
                results[sym] = {
                    "price": price,
                    "prevClose": prev,
                    "change": round(price - prev, 2),
                    "changePct": round((price / prev - 1) * 100, 2) if prev else 0,
                    "marketCap": price * meta.get("sharesOutstanding", 0),
                    "marketState": meta.get("marketState", "UNKNOWN"),
                    "live": True
                }
            except Exception:
                pass
        await asyncio.gather(*[fetch_one(s) for s in tickers])
    return results


# ─── News endpoint (simplified — no Perplexity credentials needed) ────────────

YAHOO_FEEDS = [
    ("https://feeds.finance.yahoo.com/rss/2.0/headline?s=MOD&region=US&lang=en-US", "modine"),
    ("https://feeds.finance.yahoo.com/rss/2.0/headline?s=VRT&region=US&lang=en-US", "vertiv"),
    ("https://feeds.finance.yahoo.com/rss/2.0/headline?s=MSFT&region=US&lang=en-US", "hyperscaler"),
]

BULL_KEYWORDS = {
    "modine":      ["beat","raises guidance","record","win","order","expansion","upgrade","strong","growth"],
    "hyperscaler": ["raises capex","increases spend","higher capex","accelerate","AI infrastructure"],
    "vertiv":      [],
}
BEAR_KEYWORDS = {
    "modine":      ["miss","lowers guidance","cut","downgrade","slower","delay","tariff"],
    "hyperscaler": ["cuts capex","reduces spend","pauses","slowdown","DeepSeek","cheaper model"],
    "vertiv":      ["major win","new contract","record orders"],
}
DOLLAR_MAP   = {("modine","bull"):8,("modine","bear"):-8,("hyperscaler","bull"):6,("hyperscaler","bear"):-7,("vertiv","bull"):-3,("vertiv","bear"):2}
CHANNEL_MAP  = {"modine":"financial","hyperscaler":"financial","vertiv":"financial"}
LEVER_MAP    = {"modine":"DC revenue / EBITDA","hyperscaler":"TAM / hyperscaler capex","vertiv":"Competitive share"}
REASON_MAP   = {
    ("modine","bull","financial"):  "Positive MOD news supports EBITDA trajectory.",
    ("modine","bear","financial"):  "Negative MOD news pressures EBITDA assumptions.",
    ("hyperscaler","bull","financial"): "Hyperscaler capex increase expands DC TAM.",
    ("hyperscaler","bear","financial"): "Hyperscaler capex cut shrinks near-term TAM.",
    ("vertiv","bull","financial"):  "Vertiv win tightens MOD market share assumption.",
    ("vertiv","bear","financial"):  "Vertiv stumble opens share opportunity for MOD.",
}

def score_story(story):
    bucket = story.get("bucket","hyperscaler")
    text   = (story.get("title","") + " " + story.get("summary","")).lower()
    bulls  = sum(1 for kw in BULL_KEYWORDS.get(bucket,[]) if kw in text)
    bears  = sum(1 for kw in BEAR_KEYWORDS.get(bucket,[]) if kw in text)
    if bulls == bears:
        return {"channel":"neutral","direction":"neutral","dollar_impact":0,"confidence":"low","reasoning":"No clear model signal.","lever":"none"}
    direction  = "bull" if bulls > bears else "bear"
    channel    = CHANNEL_MAP.get(bucket,"financial")
    total_hits = bulls + bears
    confidence = "high" if total_hits >= 3 else ("medium" if total_hits >= 2 else "low")
    multiplier = {"high":1.0,"medium":0.65,"low":0.35}[confidence]
    dollar     = int(round(DOLLAR_MAP.get((bucket,direction),0) * multiplier))
    reasoning  = REASON_MAP.get((bucket,direction,channel), f"{direction.capitalize()} signal in {bucket}.")
    return {"channel":channel,"direction":direction,"dollar_impact":dollar,"confidence":confidence,"reasoning":reasoning,"lever":LEVER_MAP.get(bucket,"general")}

async def fetch_rss(client, url, bucket):
    stories = []
    try:
        resp = await client.get(url, timeout=8.0, headers={"User-Agent":"Mozilla/5.0"})
        if resp.status_code != 200: return stories
        root = ET.fromstring(resp.text)
        for item in root.findall('.//item')[:4]:
            title = item.findtext('title','').strip()
            desc  = item.findtext('description', title).strip()
            link  = item.findtext('link','').strip()
            pub   = item.findtext('pubDate','').strip()
            try:
                from email.utils import parsedate_to_datetime
                ts = int(parsedate_to_datetime(pub).timestamp())
            except Exception:
                ts = int(time.time())
            if title:
                stories.append({"title":title[:120],"summary":re.sub('<[^>]+>','',desc)[:300],"source":"Yahoo Finance","url":link,"timestamp":ts,"bucket":bucket})
    except Exception:
        pass
    return stories

@app.get("/api/news")
async def news_stream():
    async def generate():
        try:
            yield f"data: {json.dumps({'type':'start'})}\n\n"
            stories = []
            seen = set()
            async with httpx.AsyncClient() as client:
                batches = await asyncio.gather(*[fetch_rss(client,url,b) for url,b in YAHOO_FEEDS], return_exceptions=True)
            for batch in batches:
                if isinstance(batch, Exception): continue
                for s in batch:
                    key = s["title"][:60].lower()
                    if key not in seen:
                        seen.add(key)
                        stories.append(s)
            stories.sort(key=lambda x: x.get("timestamp",0), reverse=True)
            stories = stories[:10]
            yield f"data: {json.dumps({'type':'count','total':len(stories)})}\n\n"
            for i, story in enumerate(stories):
                yield f"data: {json.dumps({'type':'analyzing','index':i,'title':story.get('title','')[:55]})}\n\n"
                await asyncio.sleep(0.5)
                ev = score_story(story)
                ts = story.get("timestamp", int(time.time()))
                try:
                    dt  = datetime.fromtimestamp(ts, tz=timezone.utc)
                    age = datetime.now(tz=timezone.utc) - dt
                    time_str = f"{age.days}d ago" if age.days > 0 else (f"{age.seconds//3600}h ago" if age.seconds > 3600 else f"{max(1,age.seconds//60)}m ago")
                except Exception:
                    time_str = "recently"
                card = {
                    "id": abs(hash(story.get("title","") + str(ts))),
                    "title": story.get("title",""),
                    "summary": story.get("summary","")[:300],
                    "source": story.get("source",""),
                    "url": story.get("url",""),
                    "time_str": time_str,
                    "bucket": story.get("bucket","general"),
                    **ev
                }
                yield f"data: {json.dumps({'type':'card','card':card})}\n\n"
            yield f"data: {json.dumps({'type':'done'})}\n\n"
        except Exception as e:
            yield f"data: {json.dumps({'type':'error','message':str(e)[:200]})}\n\n"

    return StreamingResponse(generate(), media_type="text/event-stream",
                             headers={"Cache-Control":"no-cache","X-Accel-Buffering":"no"})


@app.get("/api/health")
async def health():
    return {"status": "ok", "ts": int(time.time())}


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 7842))
    uvicorn.run(app, host="0.0.0.0", port=port)
