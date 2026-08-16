"""
Root CLI entry point for Master Pipeline Orchestrator.
Delegates to src.orchestrator.
"""
from src.orchestrator import execute_end_to_end_pipeline, main

if __name__ == "__main__":
    main()
