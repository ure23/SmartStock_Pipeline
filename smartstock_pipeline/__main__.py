"""Allow ``python -m smartstock_pipeline`` to run the unified ETL CLI."""

from smartstock_pipeline.cli import main

raise SystemExit(main())
