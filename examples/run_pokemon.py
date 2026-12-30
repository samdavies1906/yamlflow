"""Run examples/pokemon_pipeline.yaml: PokeAPI (public, no auth) to local CSV files.

No install or build: yamlflow is imported straight from src/ in this project. Spark
(and Java) come from the Docker image, so run it there. It needs internet access:

    docker compose run --rm --no-deps app python examples/run_pokemon.py

The CSVs land in .run_local/pokemon/ in the project, visible on your machine too, with
the logs (see _local.py).
"""

from __future__ import annotations

import argparse
import sys

from _local import ROOT, RUN_DIR, add_log_args, print_files, run_example

WORKFLOW = ROOT / "examples" / "pokemon_pipeline.yaml"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    add_log_args(parser)
    args = parser.parse_args()
    print("fetching Pokemon from PokeAPI (one list request, then one per Pokemon)")

    def show(result) -> None:
        print("pokedex (first 10):")
        result.output("pokedex").show(10, truncate=False)
        print("type_summary:")
        result.output("type_summary").show(30, truncate=False)
        print_files(RUN_DIR / "pokemon")

    return run_example(WORKFLOW, args, show)


if __name__ == "__main__":
    sys.exit(main())
