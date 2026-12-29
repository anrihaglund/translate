"""Headless Google Translate exposed as an OpenAI-compatible API (for Koharu).

Run:       run.bat                 (installs/updates what is needed, then starts)
Diagnose:  run.bat --diagnose      (use when translations stop working)
Base URL for clients: http://127.0.0.1:1337/v1      Model name: Google Translate (Japanese -> English)

Env vars (all optional):
  GT_HOST (127.0.0.1)   GT_PORT (1337)   GT_CONCURRENCY (2)   GT_DEBUG (0/1)
  GT_MIN_INTERVAL (1.0)  seconds between page loads; raise it if Google keeps blocking you
  GT_MAX_WAIT (90)       longest a request waits out a block before failing with 429
  GT_RESULT_SELECTOR    CSS selector for the translated text; tried BEFORE the built-in ones
  GT_MOBILE_SELECTOR    CSS selector for the fallback mobile page's result box
"""
import asyncio
import json
import logging
import os
import sys
import time
import uuid
from collections import OrderedDict
from contextlib import asynccontextmanager
from urllib.parse import quote, urlsplit

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from playwright.async_api import Error as PlaywrightError
from playwright.async_api import async_playwright
from pydantic import BaseModel, ConfigDict

HOST = os.getenv("GT_HOST", "127.0.0.1")
PORT = int(os.getenv("GT_PORT", "1337"))
MAX_CONCURRENCY = int(os.getenv("GT_CONCURRENCY", "2"))
DEBUG = os.getenv("GT_DEBUG", "0") == "1"
MIN_INTERVAL = float(os.getenv("GT_MIN_INTERVAL", "1.0"))
MAX_WAIT = float(os.getenv("GT_MAX_WAIT", "90"))

COOLDOWN_FIRST = 60.0  # doubles on every repeated block ...
COOLDOWN_MAX = 900.0  # ... up to this
ATTEMPTS = 3
ATTEMPT_TIMEOUT = 70.0  # a hung browser is restarted after this
RECYCLE_AFTER = 200  # page loads before starting over with a fresh browser
CACHE_SIZE = 5000

MODEL_NAME = "Google Translate"
SOURCE_LANG = "ja"
TARGET_LANG = "en"

# Max URL-encoded length of the text per request (Google rejects very long URLs).
MAX_ENCODED_CHUNK = 6000

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# ---------------------------------------------------------------------------
# SELECTORS - the only part that breaks when Google changes its page.
# They are tried in order; the first one that yields text wins.
# Override/prepend your own with the GT_RESULT_SELECTOR environment variable
# (find one with:  run.bat --diagnose ).
# ---------------------------------------------------------------------------
BUILTIN_RESULT_SELECTORS = [
    "span[data-phrase-index]",
    "[data-result-index]",
    ".ryNqvb",
    ".VIiyi",
]
# Fallback: Google's simple mobile page, which has changed far less over the years.
BUILTIN_MOBILE_SELECTORS = [".result-container", ".t0"]


def result_selectors() -> list[str]:
    user = os.getenv("GT_RESULT_SELECTOR", "").strip()
    return ([user] if user else []) + BUILTIN_RESULT_SELECTORS


def mobile_selectors() -> list[str]:
    user = os.getenv("GT_MOBILE_SELECTOR", "").strip()
    return ([user] if user else []) + BUILTIN_MOBILE_SELECTORS


logging.basicConfig(level=logging.DEBUG if DEBUG else logging.INFO)
log = logging.getLogger("translate_server")


class ChatMessage(BaseModel):
    model_config = ConfigDict(extra="allow")
    role: str  # system / user / assistant / developer / tool ...
    content: str | list[dict] | None = None


class ChatCompletionRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    model: str = MODEL_NAME
    messages: list[ChatMessage]
    stream: bool = False
    temperature: float | None = None
    max_tokens: int | None = None


semaphore = asyncio.Semaphore(MAX_CONCURRENCY)


class Blocked(HTTPException):
    """Google is refusing requests (HTTP 429 / CAPTCHA)."""

    def __init__(self, retry_after: float):
        seconds = max(1, int(retry_after + 0.999))
        super().__init__(
            status_code=429,
            detail=f"Google is rate limiting this computer. Try again in {seconds} seconds.",
            headers={"Retry-After": str(seconds)},
        )


class Throttle:
    """Spaces out page loads, and pauses all of them after a block."""

    def __init__(self):
        self.lock = asyncio.Lock()
        self.next_start = 0.0
        self.blocked_until = 0.0
        self.strikes = 0

    def remaining(self) -> float:
        return max(0.0, self.blocked_until - time.monotonic())

    async def wait_turn(self, deadline: float) -> float:
        """Wait until a page may be loaded; return the start time."""
        while True:
            if self.remaining() and self.blocked_until > deadline:
                raise Blocked(self.remaining())
            async with self.lock:
                now = time.monotonic()
                start = max(self.next_start, self.blocked_until)
                if start <= now:
                    self.next_start = now + MIN_INTERVAL
                    return now
            await asyncio.sleep(min(start - now, 1.0))

    def block(self) -> None:
        if self.remaining():  # another request already reported this block
            return
        cooldown = min(COOLDOWN_FIRST * 2**self.strikes, COOLDOWN_MAX)
        self.strikes += 1
        self.blocked_until = time.monotonic() + cooldown
        log.warning("Google blocked us. Pausing all translation for %.0f seconds.", cooldown)

    def success(self, started: float) -> None:
        # A page that was already loading when the block began proves nothing.
        if started >= self.blocked_until:
            self.strikes = 0


class Browser:
    """Owns Chromium: starts it on demand and replaces it when dead or worn out."""

    def __init__(self):
        self.lock = asyncio.Lock()
        self.playwright = self.browser = self.context = None
        self.active = self.uses = 0
        self.stale = False

    async def new_page(self):
        async with self.lock:
            dead = self.browser is None or not self.browser.is_connected()
            worn = self.active == 0 and (self.stale or self.uses >= RECYCLE_AFTER)
            if dead or worn:
                await self._close()
                await self._start()
            page = await self.context.new_page()
            self.active += 1
            self.uses += 1
            return page

    async def release(self, page) -> None:
        self.active -= 1
        await close_quietly(page.close())

    async def restart(self) -> None:
        async with self.lock:
            await self._close()

    async def _start(self) -> None:
        self.playwright = await async_playwright().start()
        self.browser = await self.playwright.chromium.launch(headless=True)
        # One shared context: consent cookies persist and requests skip context startup cost.
        self.context = await self.browser.new_context(locale="en-US", user_agent=USER_AGENT)
        self.uses, self.stale = 0, False

    async def _close(self) -> None:
        # One at a time and time-limited: any of these may already be dead or hung.
        if self.context:
            await close_quietly(self.context.close())
        if self.browser:
            await close_quietly(self.browser.close())
        if self.playwright:
            await close_quietly(self.playwright.stop())
        self.playwright = self.browser = self.context = None


throttle = Throttle()
chromium = Browser()
cache: OrderedDict[str, str] = OrderedDict()


def is_block(response) -> bool:
    url = urlsplit(response.url)
    host = url.hostname or ""
    google = host == "google.com" or host.endswith(".google.com")
    return google and (url.path.startswith("/sorry/") or response.status == 429)


def extract_latest_user_text(messages: list[ChatMessage]) -> str:
    for msg in reversed(messages):
        if msg.role != "user" or msg.content is None:
            continue
        if isinstance(msg.content, str):
            text = msg.content.strip()
        else:
            parts = [
                block.get("text", "")
                for block in msg.content
                if isinstance(block, dict) and block.get("type") == "text"
            ]
            text = "\n".join(p for p in parts if p).strip()
        if text:
            return text
    raise HTTPException(status_code=400, detail="No user text message found.")


def split_text(text: str, max_encoded: int = MAX_ENCODED_CHUNK) -> list[str]:
    """Split on line boundaries so each chunk's URL-encoded size stays under the limit."""
    chunks: list[str] = []
    current: list[str] = []
    size = 0
    for line in text.split("\n"):
        pieces = [line]
        if len(quote(line, safe="")) > max_encoded:
            step = max(1, max_encoded // 9)  # worst case: 9 encoded chars per CJK char
            pieces = [line[i : i + step] for i in range(0, len(line), step)]
        for piece in pieces:
            piece_size = len(quote(piece, safe="")) + 3  # +3 for the encoded "\n"
            if current and size + piece_size > max_encoded:
                chunks.append("\n".join(current))
                current, size = [], 0
            current.append(piece)
            size += piece_size
    if current:
        chunks.append("\n".join(current))
    return chunks


async def dismiss_consent_if_present(page) -> None:
    """Best-effort dismissal of Google's EU/EEA consent page or dialog."""
    on_consent_page = "consent.google" in page.url
    for label in ("Accept all", "Reject all", "I agree", "Agree"):
        btn = page.get_by_role("button", name=label).first
        try:
            if on_consent_page:
                await btn.wait_for(state="visible", timeout=1500)
            elif not await btn.is_visible():  # is_visible() does not wait
                continue
            await btn.click()
            if on_consent_page:
                await page.wait_for_url("**://translate.google.com/**", timeout=10000)
            else:
                await page.wait_for_timeout(300)
            return
        except PlaywrightError:
            continue


# Takes a list of CSS selectors; returns the text of the first one that matches something.
EXTRACT_JS = """(selectors) => {
    for (const sel of selectors) {
        let nodes;
        try { nodes = Array.from(document.querySelectorAll(sel)); } catch (e) { continue; }
        nodes = nodes.filter(n => !n.closest('textarea, input, [contenteditable="true"]'));
        nodes = nodes.filter(n => !nodes.some(o => o !== n && o.contains(n)));
        const text = nodes.map(n => n.innerText).join('').trim();
        if (text) return text;
    }
    return '';
}"""


async def scrape_main_page(page, blocked: list) -> str:
    """Poll the normal Google Translate page until the result stops changing."""
    selectors = result_selectors()
    previous = ""
    stable_ticks = 0
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 15.0
    while loop.time() < deadline and not blocked:
        current = await page.evaluate(EXTRACT_JS, selectors)
        if current and current == previous:
            stable_ticks += 1
            if stable_ticks >= 3:
                return current
        else:
            previous = current
            stable_ticks = 0
        await asyncio.sleep(0.25)
    return previous


async def scrape_mobile_page(page, text: str) -> str:
    """Fallback that does not depend on the main page's generated class names."""
    url = (
        f"https://translate.google.com/m?sl={SOURCE_LANG}&tl={TARGET_LANG}"
        f"&hl=en&q={quote(text, safe='')}"
    )
    await page.goto(url, wait_until="domcontentloaded", timeout=25000)
    selectors = mobile_selectors()
    try:
        await page.wait_for_selector(", ".join(selectors), timeout=8000)
    except PlaywrightError:
        return ""
    return (await page.evaluate(EXTRACT_JS, selectors)).strip()


async def translate_chunk(text: str) -> str:
    """One attempt at translating one chunk in a new page."""
    url = (
        f"https://translate.google.com/?sl={SOURCE_LANG}&tl={TARGET_LANG}"
        f"&text={quote(text, safe='')}&op=translate"
    )
    page = await chromium.new_page()
    blocked: list = []  # filled by any refused request, including background ones

    def watch(response) -> None:
        if is_block(response):
            blocked.append(response.url)

    def check_block() -> None:
        if blocked or "/sorry/" in page.url:
            throttle.block()
            chromium.stale = True  # drop the cookies once nothing is using them
            raise Blocked(throttle.remaining())

    try:
        page.on("response", watch)
        await page.goto(url, wait_until="domcontentloaded", timeout=25000)
        await dismiss_consent_if_present(page)
        check_block()

        result = await scrape_main_page(page, blocked)
        check_block()
        if result:
            return result

        log.warning("Main page selectors found nothing; trying the mobile page fallback.")
        result = await scrape_mobile_page(page, text)
        check_block()
        if result:
            return result

        raise HTTPException(
            status_code=504,
            detail=(
                "No translation found on the page. If this happens for every text, Google "
                "probably changed its layout: run 'run.bat --diagnose'."
            ),
        )
    except PlaywrightError as exc:
        check_block()
        raise HTTPException(status_code=502, detail=f"Browser error: {exc}") from exc
    finally:
        await chromium.release(page)


async def translate_with_retry(text: str, deadline: float) -> str:
    if text in cache:
        cache.move_to_end(text)
        return cache[text]

    failures = 0
    while True:
        async with semaphore:
            started = await throttle.wait_turn(deadline)
            try:
                result = await asyncio.wait_for(translate_chunk(text), ATTEMPT_TIMEOUT)
            except Blocked:
                continue  # wait_turn() sits out the cooldown, or gives up
            except HTTPException as exc:
                error = exc
            except asyncio.TimeoutError:
                await chromium.restart()
                error = HTTPException(504, "The browser stopped responding.")
            except Exception as exc:  # e.g. Chromium died or could not be started
                await chromium.restart()
                error = HTTPException(502, f"Browser error: {exc}")
            else:
                throttle.success(started)
                cache[text] = result
                if len(cache) > CACHE_SIZE:
                    cache.popitem(last=False)
                return result

        failures += 1
        if failures >= ATTEMPTS:
            raise error
        log.warning("Retrying after: %s", error.detail)
        await asyncio.sleep(failures)


async def translate_in_browser(text: str, deadline: float | None = None) -> str:
    if deadline is None:
        deadline = time.monotonic() + MAX_WAIT
    return "\n".join([await translate_with_retry(chunk, deadline) for chunk in split_text(text)])


def parse_segments_payload(text: str) -> dict | None:
    """Koharu sends {"source_language":..,"target_language":..,"segments":[{"id":0,"text":".."},..]}."""
    if not text.startswith("{"):
        return None
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return None
    segs = data.get("segments") if isinstance(data, dict) else None
    if isinstance(segs, list) and all(isinstance(x, dict) and "text" in x for x in segs):
        return data
    return None


async def translate_segments(payload: dict) -> str:
    """Translate each segment separately; reply as {"translations":[{"id":..,"text":..}]}."""
    segments = payload["segments"]
    unique = list(dict.fromkeys(str(x["text"]) for x in segments if str(x["text"]).strip()))
    deadline = time.monotonic() + MAX_WAIT  # shared by the whole request
    tasks = [asyncio.create_task(translate_in_browser(t, deadline)) for t in unique]
    try:
        for done in asyncio.as_completed(tasks):
            try:
                await done
            except Blocked:
                raise  # fail loudly; finished segments are cached for the next try
            except Exception:  # noqa: BLE001 - reported per segment below
                pass
    finally:
        for task in tasks:
            task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
    mapping: dict[str, str] = {}
    errors = []
    for src, res in zip(unique, results):
        if isinstance(res, BaseException):
            errors.append(res)
            log.warning("Segment failed (%r): %s", src, res)
        else:
            mapping[src] = res
    if unique and not mapping:
        raise errors[0] if isinstance(errors[0], HTTPException) else HTTPException(502, str(errors[0]))
    translations = [
        {"id": seg.get("id"), "text": mapping.get(str(seg["text"]), seg["text"])}
        for seg in segments
    ]
    return json.dumps({"translations": translations}, ensure_ascii=False)


async def close_quietly(awaitable, timeout: float = 2.0) -> None:
    """Close something without ever hanging or raising (Ctrl+C may already have killed it)."""
    try:
        await asyncio.wait_for(awaitable, timeout)
    except BaseException as exc:  # noqa: BLE001 - shutdown must never fail or stall
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            raise
        log.debug("Ignored error while closing: %r", exc)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Start the browser now so that a broken installation shows up immediately.
    await chromium.release(await chromium.new_page())
    try:
        yield
    finally:
        # Time-limited: on Windows, Ctrl+C also kills the Playwright driver and Chromium.
        await close_quietly(chromium.restart(), timeout=1.5)


app = FastAPI(title="Headless Google Translate OpenAI Shim", lifespan=lifespan)


@app.get("/health")
async def health():
    wait = int(throttle.remaining())
    return {"status": "rate_limited" if wait else "ok", "retry_after": wait}


@app.get("/v1/models")
async def list_models():
    return {
        "object": "list",
        "data": [
            {"id": MODEL_NAME, "object": "model", "created": int(time.time()), "owned_by": "local-translate"}
        ],
    }


def rough_tokens(text: str) -> int:
    return max(1, (len(text) + 3) // 4)


@app.post("/v1/chat/completions")
async def chat_completions(req: ChatCompletionRequest):
    source_text = extract_latest_user_text(req.messages)
    log.debug("Request text=%r", source_text)
    for m in req.messages:
        if m.role in ("system", "developer"):
            log.debug("System prompt: %r", m.content)

    payload = parse_segments_payload(source_text)
    if payload is not None:
        translated = await translate_segments(payload)
    else:
        translated = await translate_in_browser(source_text)
    log.debug("Translated: %s", translated)

    completion_id = f"chatcmpl-{uuid.uuid4().hex[:24]}"
    created = int(time.time())
    prompt_tokens = rough_tokens(source_text)
    completion_tokens = rough_tokens(translated)

    if req.stream:

        async def event_generator():
            chunk = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": MODEL_NAME,
                "choices": [
                    {
                        "index": 0,
                        "delta": {"role": "assistant", "content": translated},
                        "finish_reason": None,
                    }
                ],
            }
            yield f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"

            final_chunk = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": MODEL_NAME,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            }
            yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n"
            yield "data: [DONE]\n\n"

        return StreamingResponse(event_generator(), media_type="text/event-stream")

    return {
        "id": completion_id,
        "object": "chat.completion",
        "created": created,
        "model": MODEL_NAME,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": translated},
                "finish_reason": "stop",
            }
        ],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
    }


# ---------------------------------------------------------------------------
# --diagnose: helps you find a new selector when Google changes its layout
# ---------------------------------------------------------------------------
DIAG_FIND_JS = """() => {
    const re = /^(hello|hi|good (afternoon|day|morning))[.!,]?$/i;
    const describe = el => {
        const attrs = Array.from(el.attributes)
            .filter(a => a.name !== 'class' && a.name !== 'style')
            .map(a => a.name + (a.value && a.value.length < 25 ? '="' + a.value + '"' : ''))
            .join(' ');
        const cls = el.classList.length ? '.' + Array.from(el.classList).join('.') : '';
        return el.tagName.toLowerCase() + cls + (attrs ? '  [' + attrs + ']' : '');
    };
    const hits = Array.from(document.body.querySelectorAll('*')).filter(el =>
        !el.closest('textarea, input, script, style') && re.test((el.innerText || '').trim()));
    const innermost = hits.filter(el => !hits.some(o => o !== el && el.contains(o)));
    return innermost.map(el => {
        const chain = [];
        let cur = el;
        for (let i = 0; i < 3 && cur && cur !== document.body; i++) {
            chain.push(describe(cur));
            cur = cur.parentElement;
        }
        return { text: el.innerText.trim(), chain };
    });
}"""


async def run_diagnose() -> None:
    test_text = "こんにちは"  # translates to "Hello" / "Hi"
    print(f"Opening Google Translate with the test text {test_text!r} ...\n")
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        context = await browser.new_context(locale="en-US", user_agent=USER_AGENT)
        page = await context.new_page()
        url = (
            f"https://translate.google.com/?sl={SOURCE_LANG}&tl={TARGET_LANG}"
            f"&text={quote(test_text, safe='')}&op=translate"
        )
        await page.goto(url, wait_until="domcontentloaded", timeout=25000)
        await dismiss_consent_if_present(page)
        await page.wait_for_timeout(4000)

        print("== 1. Your current selectors ==")
        working = False
        for sel in result_selectors():
            try:
                found = await page.evaluate(EXTRACT_JS, [sel])
            except PlaywrightError as exc:
                found = f"(invalid selector: {exc})"
            ok = bool(found) and not found.startswith("(invalid")
            working = working or ok
            print(f"  {'OK  ' if ok else 'FAIL'} {sel!r:40} -> {found!r}")

        print("\n== 2. Elements on the page whose text looks like the translation ==")
        hits = await page.evaluate(DIAG_FIND_JS)
        if not hits:
            print("  none found (blocked by CAPTCHA/consent page? see gt_diagnose.png)")
        for hit in hits:
            print(f"  text: {hit['text']!r}")
            for depth, desc in enumerate(hit["chain"]):
                print(f"    {'  ' * depth}{'self' if depth == 0 else 'parent ' + str(depth)}: {desc}")
            print()

        await page.screenshot(path="gt_diagnose.png", full_page=True)
        with open("gt_diagnose.html", "w", encoding="utf-8") as fh:
            fh.write(await page.content())
        await browser.close()

    print("Saved gt_diagnose.png and gt_diagnose.html in the current folder.\n")
    if working:
        print("At least one selector works, so selectors are probably not your problem.")
    print(
        "HOW TO FIX: in section 2, pick the element whose text is the translation (the 'self' line,\n"
        "or a parent that contains ONLY the translation). Turn it into a CSS selector:\n"
        "  - an attribute like [data-foo]   ->  span[data-foo]   (attributes are the most stable)\n"
        "  - classes like div.abc.def       ->  div.abc.def or just .abc\n"
        "Then restart the server with it, e.g. in PowerShell:\n"
        "  $env:GT_RESULT_SELECTOR='span.NEWCLASS'; .\\run.bat\n"
        "To make it permanent, add it at the top of BUILTIN_RESULT_SELECTORS in this file."
    )


if __name__ == "__main__":
    if "--diagnose" in sys.argv:
        asyncio.run(run_diagnose())
    else:
        # Don't wait for lingering keep-alive connections when shutting down.
        uvicorn.run(app, host=HOST, port=PORT, timeout_graceful_shutdown=1)
        # Everything is closed (or was given its chance to); skip Python's slow interpreter
        # teardown, which can block on the Playwright driver's leftover pipes and threads.
        logging.shutdown()
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(0)
