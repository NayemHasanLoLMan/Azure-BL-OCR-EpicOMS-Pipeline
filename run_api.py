import uvicorn

from ocr import load_config

if __name__ == "__main__":
    api_cfg = load_config().get("api", {})
    uvicorn.run(
        "backend.app:app",
        host=str(api_cfg.get("host", "0.0.0.0")),
        port=int(api_cfg.get("port", 8000)),
        reload=False,
    )
