import uvicorn

from src.infrastructure.config.app import PORT, create_app

app = create_app()


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT)
