### Building

```bash
python -m venv venv
venv\Scripts\Activate.ps1
pip install fastapi uvicorn playwright pydantic
playwright install chromium

python translate_server.py
```
