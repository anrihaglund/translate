# Handoff

One-file server (`googletranslate.py`) plus a Windows launcher (`run.bat` -> `run.ps1`). It is separate from Koharu: nothing here goes into the app's repo.

- Contract: Koharu sends `{"segments": [{"id", "text"}, ...]}` as the user message and expects `{"translations": [{"id", "text"}, ...]}`. A failed segment returns its source text; the request fails only if all fail. Exception: a rate limit fails the whole request with 429, so untranslated text never passes as success.
- Google's page layout is the fragile part (`BUILTIN_*_SELECTORS`, `--diagnose`).
- Google can refuse the mobile fallback page while the main page works, so a refusal there does not pause translation.
- A page's segments go to Google together, one per line, because one load per segment gets rate limited. If the reply's line count differs, they are loaded one by one. So a segment is always a single line: its own line breaks are treated as wrapping.
- Only `/sorry/` pages and a 429 from translate.google.com count as a block; the page's other Google requests (logging, ads) don't.
- Dependencies are minimums in `requirements.txt`; the launcher always moves to the newest. Keep Python's minimum in `run.ps1` at or above what those releases need.
- `run.ps1` must stay ASCII and work in Windows PowerShell 5.1.
