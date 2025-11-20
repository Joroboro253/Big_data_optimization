from __future__ import annotations

from typing import List

import typer

from compression_benchmark import run as run_compression
from format_comparison import run as run_format
from partitioning_benchmark import run as run_partition
from tier_management_benchmark import run as run_tier

app = typer.Typer(help="Benchmark entrypoint for the data optimization demo.")


@app.command()
def compression(
    datasets: List[str] = typer.Argument(..., help="Paths to datasets to evaluate."),
    output: str = typer.Option("./benchmarks/output", "--output", "-o", help="Directory for temporary artifacts."),
) -> None:
    typer.echo("Running compression benchmarks...")
    result = run_compression(datasets, output)
    typer.echo(result)


@app.command()
def partitioning(source: str, output: str) -> None:
    typer.echo("Running partitioning benchmarks...")
    result = run_partition(source, output)
    typer.echo(result)


@app.command()
def formats(source: str, output: str) -> None:
    typer.echo("Comparing file formats...")
    result = run_format(source, output)
    typer.echo(result)


@app.command("tier-management")
def tier_management(
    data_size_gb: float = typer.Argument(..., help="Total dataset size in GB."),
    access_per_day: float = typer.Argument(..., help="Average daily accesses."),
    migration_volume_gb: float = typer.Option(
        50.0, "--migration-volume", "-m", help="Volume of data moved during tier migration (GB)."
    ),
    output: str = typer.Option("./benchmarks/output", "--output", "-o", help="Directory for benchmark artifacts."),
) -> None:
    typer.echo("Running tier management benchmark...")
    result = run_tier(data_size_gb, access_per_day, migration_volume_gb, output)
    typer.echo(result)


if __name__ == "__main__":
    app()

