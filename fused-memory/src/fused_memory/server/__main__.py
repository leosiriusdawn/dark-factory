"""Program entry of the Fused Memory MCP server: ``python -m fused_memory.server``."""

from dotenv import load_dotenv


def run() -> None:
    """Load ``.env``, then import and run the server: mem0 reads ``MEM0_TELEMETRY`` when it is first imported."""
    load_dotenv()

    from fused_memory.server.main import main

    main()


if __name__ == '__main__':
    run()
