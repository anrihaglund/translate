# translate

Headless Google Translate (Japanese to English) behind an OpenAI-compatible API, for Koharu.

## Run (Windows)

Double-click `run.bat`, or run `.\run.bat` in PowerShell.

Every start it installs whatever is missing and updates what is outdated: Python (only if there is no 3.11 or later), a virtual environment in `.venv`, the packages in `requirements.txt` and Playwright's headless Chromium. If it is all current, it goes straight to the server. An existing Python is never upgraded.

- Base URL: `http://127.0.0.1:1337/v1`
- Model: `Google Translate`

## When translations stop working

Run `.\run.bat --diagnose` and follow its output. Settings are environment variables, listed at the top of `googletranslate.py`.

## Rate limits

After heavy use Google may block your computer for a while. The server sends a whole page's texts in one page load to stay under that limit. If Google still refuses, it restarts its browser (fresh cookies and cache) and tries once more; if that is refused too, it pauses, retries by itself, and answers 429 with the time left if the wait is too long. Restarting is not needed. A fresh browser does not help when Google blocks your internet address; only waiting does. If that happens often, set `GT_MIN_INTERVAL` to 10 or more.
