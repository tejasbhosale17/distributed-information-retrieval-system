import uvicorn

from .settings import Settings


def main() -> None:
    Settings.from_environment()
    uvicorn.run(
        "embedding_service.api:app",
        host="0.0.0.0",
        port=8081,
        timeout_keep_alive=5,
    )


if __name__ == "__main__":
    main()
