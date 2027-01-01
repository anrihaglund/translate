"""Headless Google Translate exposed as an OpenAI-compatible API (for Koharu).

Run:       run.bat                 (installs/updates what is needed, then starts)
Diagnose:  run.bat --diagnose      (use when translations stop working)
Base URL for clients: http://127.0.0.1:1337/v1      Model name: Google Translate (Japanese -> English)

Env vars (all optional):
  GT_HOST (127.0.0.1)   GT_PORT (1337)   GT_CONCURRENCY (2)   GT_DEBUG (0/1)
  GT_MIN_INTERVAL (3.0)  seconds between page loads; raise it if Google keeps blocking you
  GT_MAX_WAIT (480)      longest a request waits out a block before failing with 429
  GT_RESULT_SELECTOR    CSS selector for the translated text; tried BEFORE the built-in ones
  GT_MOBILE_SELECTOR    CSS selector for the fallback mobile page's result box
"""
import asyncio
import json
import logging
import os
import re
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
MIN_INTERVAL = float(os.getenv("GT_MIN_INTERVAL", "3.0"))
# Under Koharu's 10 minute reply timeout, with room for the last page load.
MAX_WAIT = float(os.getenv("GT_MAX_WAIT", "480"))
RESET_DELAY = 5.0  # before trying again with a fresh browser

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

SENTENCE_END = "。．！？!?‼⁉…‥♪♡♥"
CLOSERS = "」』）)】"
# A sentence with its end marks and closing brackets, or a last one without any.
SENTENCE = re.compile(f"[^{SENTENCE_END}]*[{SENTENCE_END}]+[{CLOSERS}]*|[^{SENTENCE_END}]+")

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
    """Spaces out page loads, and reacts to a block.

    The first refusal gets a fresh browser and another try. If that is refused
    too, all loading pauses, for longer each time.
    """

    def __init__(self):
        self.lock = asyncio.Lock()
        self.next_start = 0.0
        self.blocked_until = 0.0
        self.strikes = 0
        self.reset_at = 0.0  # when a fresh browser was last asked for
        self.reset_tried = False  # ... and no page has succeeded since
        self.mobile_refused_until = 0.0  # the fallback page alone, see try_mobile_page()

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

    def block(self, started: float) -> None:
        # Another request already reported this, or the page was from the old browser.
        if self.remaining() or started < self.reset_at:
            return
        if not self.reset_tried:
            self.reset_tried = True
            self.reset_at = time.monotonic()
            self.next_start = max(self.next_start, self.reset_at + RESET_DELAY)
            log.warning("Google refused a page. Trying again with a fresh browser.")
            return
        cooldown = min(COOLDOWN_FIRST * 2**self.strikes, COOLDOWN_MAX)
        self.strikes += 1
        self.blocked_until = time.monotonic() + cooldown
        log.warning("Google blocked us. Pausing all translation for %.0f seconds.", cooldown)

    def success(self, started: float) -> None:
        # A page that was already loading when the block began proves nothing.
        if started >= max(self.blocked_until, self.reset_at):
            self.strikes = 0
            self.reset_tried = False


class Browser:
    """Owns Chromium: starts it on demand and replaces it when dead or worn out."""

    def __init__(self):
        self.lock = asyncio.Lock()
        self.playwright = self.browser = self.context = None
        self.active = self.uses = 0
        self.stale = False

    async def new_page(self):
        while self.stale and self.active:  # let the old browser's pages finish first
            await asyncio.sleep(0.1)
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
        context, browser, playwright = self.context, self.browser, self.playwright
        self.playwright = self.browser = self.context = None

        async def shut_down() -> None:
            # One at a time and time-limited: any of these may already be dead or hung.
            if context:
                await close_quietly(context.close())
            if browser:
                await close_quietly(browser.close())
            if playwright:
                await close_quietly(playwright.stop())

        # A cancelled caller must not leave half of the browser running.
        await asyncio.shield(shut_down())


throttle = Throttle()
chromium = Browser()
cache: OrderedDict[str, str] = OrderedDict()


def is_block(response) -> bool:
    url = urlsplit(response.url)
    host = url.hostname or ""
    if host != "google.com" and not host.endswith(".google.com"):
        return False
    # A page also calls other Google hosts (logging, ads). One of those saying
    # "too many requests" does not stop translation.
    return url.path.startswith("/sorry/") or (host == "translate.google.com" and response.status == 429)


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


def join_wrapped(text: str) -> str:
    """Undo line wrapping in a speech bubble, so that a sentence is translated as a whole.

    Blank lines, and breaks after the end of a sentence, are kept.
    """
    lines = [line.strip() for line in text.split("\n")]
    joined = lines[0]
    for previous, line in zip(lines, lines[1:]):
        if previous and line and previous.rstrip(CLOSERS)[-1:] not in SENTENCE_END:
            # Japanese needs no space between the two halves; Latin words do.
            joined += (" " if previous[-1].isascii() and line[0].isascii() else "") + line
        else:
            joined += "\n" + line
    return joined


def split_line(line: str, max_encoded: int) -> list[str]:
    """Cut an over-long line into pieces under the limit, after a sentence where possible."""
    if len(quote(line, safe="")) <= max_encoded:
        return [line]
    step = max(1, max_encoded // 9)  # worst case: 9 encoded chars per CJK char
    pieces: list[str] = []
    current = ""
    for sentence in SENTENCE.findall(line):
        if current and len(quote(current + sentence, safe="")) > max_encoded:
            pieces.append(current)
            current = ""
        current += sentence
        while len(quote(current, safe="")) > max_encoded:  # one enormous sentence
            pieces.append(current[:step])
            current = current[step:]
    if current:
        pieces.append(current)
    return pieces


def split_text(text: str, max_encoded: int = MAX_ENCODED_CHUNK) -> list[tuple[str, str]]:
    """Split so that each chunk's URL-encoded size stays under the limit.

    Returns (separator, chunk) pairs; the separator goes before the chunk's translation.
    """
    chunks: list[tuple[str, str]] = []
    current: list[str] = []
    size = 0

    def flush() -> None:
        nonlocal size
        if current:
            chunks.append(("\n", "\n".join(current)))
            current.clear()
            size = 0

    for line in text.split("\n"):
        pieces = split_line(line, max_encoded)
        if len(pieces) > 1:  # the pieces of one line must not come back on separate lines
            flush()
            chunks.extend(("\n" if i == 0 else " ", piece) for i, piece in enumerate(pieces))
            continue
        line_size = len(quote(line, safe="")) + 3  # +3 for the encoded "\n"
        if size + line_size > max_encoded:
            flush()
        current.append(line)
        size += line_size
    flush()
    chunks[0] = ("", chunks[0][1])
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
    // Google keeps the space between two sentences outside the matched elements.
    const spaced = (a, b) => {
        while (a.parentElement && !a.parentElement.contains(b)) a = a.parentElement;
        for (let s = a.nextSibling; s && !s.contains(b); s = s.nextSibling)
            if (s.nodeType === Node.TEXT_NODE && !s.textContent.trim()) return true;
        return false;
    };
    for (const sel of selectors) {
        let nodes;
        try { nodes = Array.from(document.querySelectorAll(sel)); } catch (e) { continue; }
        nodes = nodes.filter(n => !n.closest('textarea, input, [contenteditable="true"]'));
        nodes = nodes.filter(n => !nodes.some(o => o !== n && o.contains(n)));
        const text = nodes.map((n, i) => {
            const part = n.innerText;
            return (i && !/^\\s/.test(part) && spaced(nodes[i - 1], n) ? ' ' : '') + part;
        }).join('').trim();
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


async def try_mobile_page(page, text: str, blocked: list) -> str:
    """The fallback's translation, or "" if it has none.

    Google can refuse this page while the main one still works, so a refusal here is
    not treated as a rate limit. The page is left alone for a while instead.
    """
    if time.monotonic() < throttle.mobile_refused_until:
        return ""
    try:
        result = await scrape_mobile_page(page, text)
    except PlaywrightError:
        if not (blocked or "/sorry/" in page.url):
            raise
        result = ""
    if blocked or "/sorry/" in page.url:
        throttle.mobile_refused_until = time.monotonic() + COOLDOWN_MAX
        log.warning("Google refused the mobile page; not trying it for %.0f minutes.", COOLDOWN_MAX / 60)
        return ""
    return result


async def translate_chunk(text: str) -> str:
    """One attempt at translating one chunk in a new page."""
    url = (
        f"https://translate.google.com/?sl={SOURCE_LANG}&tl={TARGET_LANG}"
        f"&text={quote(text, safe='')}&op=translate"
    )
    page = await chromium.new_page()
    started = time.monotonic()
    blocked: list = []  # filled by any refused request, including background ones

    def watch(response) -> None:
        if is_block(response):
            blocked.append(response.url)

    def check_block() -> None:
        if blocked or "/sorry/" in page.url:
            throttle.block(started)
            chromium.stale = True  # restart it, which drops the cookies and cache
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
        result = await try_mobile_page(page, text, blocked)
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


def remember(text: str, result: str) -> None:
    cache[text] = result
    if len(cache) > CACHE_SIZE:
        cache.popitem(last=False)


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
                remember(text, result)
                return result

        failures += 1
        if failures >= ATTEMPTS:
            raise error
        log.warning("Retrying after: %s", error.detail)
        await asyncio.sleep(failures)


async def translate_in_browser(text: str, deadline: float | None = None) -> str:
    if deadline is None:
        deadline = time.monotonic() + MAX_WAIT
    translated = ""
    for separator, chunk in split_text(text):
        translated += separator
        if chunk.strip():  # a blank line between two cut lines needs no page load
            translated += await translate_with_retry(chunk, deadline)
    return translated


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


def batch_lines(lines: list[str], max_encoded: int = MAX_ENCODED_CHUNK) -> list[list[str]]:
    """Group lines so that each group fits in one page load."""
    batches: list[list[str]] = []
    size = 0
    for line in lines:
        line_size = len(quote(line, safe="")) + 3  # +3 for the encoded "\n"
        if not batches or size + line_size > max_encoded:
            batches.append([])
            size = 0
        batches[-1].append(line)
        size += line_size
    return batches


async def translate_lines(lines: list[str], deadline: float, done: dict, errors: list) -> None:
    """Translate one-line texts with a single page load, adding them to done.

    If the reply's lines don't match up with them, each is loaded on its own.
    """
    try:
        reply = await translate_in_browser("\n".join(lines), deadline)
    except Blocked:
        raise  # fail loudly; finished lines are cached for the next try
    except HTTPException as exc:
        log.warning("Translation failed for %r: %s", lines, exc.detail)
        errors.append(exc)
        return
    results = [result.strip() for result in reply.split("\n")]
    if len(lines) == 1:
        results = [" ".join(filter(None, results))]
    if len(results) != len(lines) or not all(results):
        log.warning("Got %d lines back for %d; translating them one by one.", len(results), len(lines))
        for line in lines:
            await translate_lines([line], deadline, done, errors)
        return
    for line, result in zip(lines, results):
        done[line] = result
        remember(line, result)


async def translate_segments(payload: dict) -> str:
    """Translate a page's segments together; reply as {"translations":[{"id":..,"text":..}]}.

    One page load for many segments is what keeps Google from rate limiting us.
    """
    segments = payload["segments"]
    # Each segment becomes one line, so that the reply can be split up again.
    lines = {
        text: re.sub(r"\n+", " ", join_wrapped(text))
        for text in (str(x["text"]) for x in segments)
        if text.strip()
    }
    done = {line: cache[line] for line in lines.values() if line in cache}
    errors: list[HTTPException] = []
    deadline = time.monotonic() + MAX_WAIT  # shared by the whole request
    for batch in batch_lines([x for x in dict.fromkeys(lines.values()) if x not in done]):
        await translate_lines(batch, deadline, done, errors)
    if errors and not done:
        raise errors[0]
    translations = [
        {"id": seg.get("id"), "text": done.get(lines.get(str(seg["text"])), seg["text"])}
        for seg in segments
    ]
    return json.dumps({"translations": translations}, ensure_ascii=False)


async def close_quietly(awaitable, timeout: float = 2.0) -> None:
    """Close something without hanging or raising (Ctrl+C may already have killed it).

    Cancelling the caller still works.
    """
    try:
        await asyncio.wait_for(awaitable, timeout)
    except BaseException as exc:  # noqa: BLE001 - shutdown must never fail or stall
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            raise
        if isinstance(exc, asyncio.CancelledError) and asyncio.current_task().cancelling():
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
