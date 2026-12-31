# Handoff

One-file server (`googletranslate.py`) plus a Windows launcher (`run.bat` -> `run.ps1`). It is separate from Koharu: nothing here goes into the app's repo.

- Contract: Koharu sends `{"segments": [{"id", "text"}, ...]}` as the user message and expects `{"translations": [{"id", "text"}, ...]}`. A failed segment returns its source text; the request fails only if all fail. Exception: a rate limit fails the whole request with 429, so untranslated text never passes as success.
- Google's page layout is the fragile part (`BUILTIN_*_SELECTORS`, `--diagnose`).
- Google can refuse the mobile fallback page while the main page works, so a refusal there does not pause translation.
- Line breaks inside a segment are treated as wrapping and removed, except after the end of a sentence or around blank lines.
- Dependencies are minimums in `requirements.txt`; the launcher always moves to the newest. Keep Python's minimum in `run.ps1` at or above what those releases need.
- `run.ps1` must stay ASCII and work in Windows PowerShell 5.1.
