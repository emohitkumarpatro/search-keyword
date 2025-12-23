import asyncio
import time
from collections import deque
from urllib.parse import urlparse, urljoin
from concurrent.futures import ThreadPoolExecutor

from fastapi import FastAPI, WebSocket
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware

from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager

# -------------------- APP SETUP --------------------


app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# -------------------- GLOBAL STATE --------------------

clients = []
crawler_running = False
stop_requested = False

visited = set()
results = set()

executor = ThreadPoolExecutor(max_workers=1)

# -------------------- WEBSOCKET --------------------

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    clients.append(ws)

    try:
        while True:
            msg = await ws.receive_json()
            if msg.get("action") == "STOP":
                global stop_requested
                stop_requested = True
    except:
        clients.remove(ws)


async def broadcast(data: dict):
    for ws in clients:
        await ws.send_json(data)

# -------------------- SELENIUM --------------------

def create_driver():
    options = Options()

    # 🔴 COMMENT THIS LINE IF YOU WANT TO SEE CHROME
    # options.add_argument("--headless=new")

    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--window-size=1920,1080")

    service = Service(ChromeDriverManager().install())
    return webdriver.Chrome(service=service, options=options)

# -------------------- BLOCKING CRAWLER (THREAD) --------------------

def crawl_blocking(start_url, keyword, max_pages=50, delay=1):
    global crawler_running, stop_requested

    crawler_running = True
    stop_requested = False
    visited.clear()
    results.clear()

    driver = create_driver()
    queue = deque([start_url])
    domain = urlparse(start_url).netloc

    while queue and not stop_requested and len(visited) < max_pages:
        url = queue.popleft()

        if url in visited:
            asyncio.run(broadcast({"type": "log", "msg": f"Skipping duplicate: {url}"}))
            continue

        visited.add(url)
        asyncio.run(broadcast({"type": "log", "msg": f"Visiting: {url}"}))

        try:
            driver.get(url)
            time.sleep(2)

            text = driver.find_element("tag name", "body").text.lower()
            if keyword.lower() in text:
                results.add(url)
                asyncio.run(broadcast({"type": "match", "url": url}))

            links = driver.find_elements("tag name", "a")
            for a in links:
                href = a.get_attribute("href")
                if not href:
                    continue

                href = urljoin(url, href)
                parsed = urlparse(href)
                clean = f"{parsed.scheme}://{parsed.netloc}{parsed.path}".rstrip("/")

                if parsed.netloc == domain and clean not in visited:
                    queue.append(clean)

            asyncio.run(broadcast({
                "type": "progress",
                "visited": len(visited),
                "queue": len(queue),
                "matches": len(results)
            }))

            time.sleep(delay)

        except Exception as e:
            asyncio.run(broadcast({"type": "error", "msg": str(e)}))

    driver.quit()
    crawler_running = False
    asyncio.run(broadcast({"type": "done", "results": list(results)}))

# -------------------- API --------------------

@app.post("/start")
async def start(payload: dict):
    if crawler_running:
        return {"status": "already running"}

    loop = asyncio.get_running_loop()
    loop.run_in_executor(
        executor,
        crawl_blocking,
        payload["startUrl"],
        payload["keyword"]
    )

    return {"status": "started"}

# -------------------- UI --------------------

@app.get("/", response_class=HTMLResponse)
def ui():
    with open("index.html", "r") as f:
        return f.read()
