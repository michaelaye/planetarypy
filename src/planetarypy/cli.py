"""PlanetaryPy unified CLI.

Usage:
    plp fetch mro.ctx.edr P02_001916_2221_XI_42N027W
    plp indexes peek mro.hirise.edr
    plp catalog build

Instrument verbs (hibrowse, hiedr, himos, hitif, ctxqv, ctx-migrate) come from
the planetarypy-hirise and planetarypy-ctx packages, which mount them here
through the ``planetarypy.cli_plugins`` entry point.
"""

import re
import sys
import textwrap
from contextlib import contextmanager, nullcontext
from pathlib import Path

import click
import typer


def _apply_warning_filters() -> None:
    """Apply DeprecationWarning suppression per the user's config.

    Default ``filter_deprecation_warnings = true`` silences
    DeprecationWarning during CLI execution so end users aren't shown
    upstream noise (e.g. Typer's ``shell_complete=``-is-deprecated
    notice, which is a known signal we accept — see
    :func:`_shell_complete_index_key`).

    Devs working on planetarypy can opt in to seeing the warnings as
    reminders by setting ``filter_deprecation_warnings = false`` in
    ``~/.planetarypy_config.toml``. Standard Python ``-W`` flags and
    ``PYTHONWARNINGS`` env var still work — they're not overridden,
    they just stack with ours.

    Called at module top so the filter is installed before Typer
    compiles commands (which is when the wrapped warnings actually fire).
    """
    try:
        from planetarypy.config import config
        val = config["filter_deprecation_warnings"]
    except Exception:
        val = ""
    should_filter = True if val in ("", None) else bool(val)
    if should_filter:
        import warnings
        warnings.filterwarnings("ignore", category=DeprecationWarning)


_apply_warning_filters()


def _resolved_max_table_rows(override: int | None) -> int:
    """Resolve the row-display threshold for table-vs-CSV auto-switching.

    Order:
      1. Explicit CLI flag value (``override``) wins when not ``None``.
      2. Config value ``max_table_rows`` (~/.planetarypy_config.toml).
      3. Hardcoded fallback of ``4`` if the config is unreadable or the
         key is absent (older installs without the backfill yet).
    """
    if override is not None:
        return override
    try:
        from planetarypy.config import config
        val = config["max_table_rows"]
    except Exception:
        val = ""
    if isinstance(val, int) and val > 0:
        return val
    return 3


app = typer.Typer(
    name="plp",
    help="PlanetaryPy — Python tools for planetary science data access.",
    no_args_is_help=True,
    context_settings={"help_option_names": ["-h", "--help"]},
)

# Help-panel labels used by every command's `rich_help_panel` arg so
# the `plp --help` output groups verbs by intent. typer/rich-click
# decides the panel rendering order internally (not by source order or
# alphabetical) — the grouping itself is what matters; the order isn't
# worth fighting.
_PANEL_DISCOVERY  = "Discovery & browsing"
_PANEL_INSPECT    = "Inspect a product"
_PANEL_FETCH      = "Fetch & download"
_PANEL_VISUALIZE  = "Visualize"
_PANEL_SCIENCE    = "Science computations"
_PANEL_MAINTAIN   = "Maintenance"


# ── fetch ────────────────────────────────────────────────────────────


def _complete_product_id(ctx: click.Context, args: list[str], incomplete: str) -> list[str]:
    """Context-aware tab completion for product IDs based on the key argument.

    Routes the dotted ``key`` argument to :func:`planetarypy.pds.complete_pid`,
    which handles every registered PDS index uniformly (per-index column
    selection, prefix stripping, and bare-PID normalization come from
    :class:`planetarypy.catalog._index_resolver.IndexConfig`). Both forms are
    accepted: a direct index key (``cassini.iss.index``, used by ``plp meta``)
    or a catalog product key (``cassini.iss.edr_sat``, used by ``plp fetch``).
    """
    key = ctx.params.get("key", "")
    if not key:
        return []
    try:
        from planetarypy.pds import complete_pid
        from planetarypy.pds.utils import _all_dotted_index_keys

        if key in _all_dotted_index_keys():
            return complete_pid(incomplete, key)

        from planetarypy.catalog._index_resolver import INDEX_REGISTRY
        parts = tuple(key.split("."))
        if len(parts) == 3 and parts in INDEX_REGISTRY:
            return complete_pid(incomplete, INDEX_REGISTRY[parts].index_key)
    except Exception:
        pass
    return []


def _require_index_key(key: str) -> str:
    """Validate a dotted index key, or exit cleanly.

    Thin adapter over :func:`planetarypy.pds.utils.validate_index_key`: the
    library raises, the CLI prints and exits without a traceback. Was open-coded
    at five call sites and missing from a sixth.
    """
    from planetarypy.pds.utils import validate_index_key

    try:
        return validate_index_key(key)
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)


@app.command(rich_help_panel=_PANEL_FETCH)
def fetch(
    ctx: typer.Context,
    key: str = typer.Argument(None, help="Dotted product key, e.g. mro.ctx.edr"),
    product_ids: list[str] = typer.Argument(
        None,
        help="One or more product identifiers. Optional when --pids-from is given.",
        autocompletion=_complete_product_id,
    ),
    pids_from: Path = typer.Option(
        None, "--pids-from",
        help="Read PIDs from PATH. Plain text → one PID per line "
             "(blanks + '#'-comments ignored); .csv → parse and "
             "auto-detect the PID column via the index registry, or "
             "specify --pid-key. Use '-' for stdin (treated as plain "
             "text). Mutually exclusive with positional PIDs.",
    ),
    pid_key: str = typer.Option(
        None, "--pid-key",
        help="When --pids-from is a CSV, name the column to read PIDs "
             "from. Overrides the auto-detection that uses --key.",
    ),
    pid_suffix: str = typer.Option(
        None, "--pid-suffix",
        help="Append this string to every PID read from --pids-from. "
             "E.g. --pid-suffix _RED turns each HiRISE obsid into the "
             "corresponding RED product. Ignored when PIDs are supplied "
             "as positional arguments.",
    ),
    prefix: bool = typer.Option(
        False, "--prefix",
        help="Treat each PID that has no exact PRODUCT_ID match but is a "
             "leading prefix of real ones as a request for ALL matching "
             "products (e.g. a HiRISE obsid → every CCD product). Reads "
             "the index to resolve; requires KEY to be a registered PDS "
             "index. Off by default to avoid surprise bulk downloads.",
    ),
    workers: int = typer.Option(
        4, "--workers", "-w",
        help="Parallel download threads in batch mode (default 4).",
    ),
    report: str = typer.Option(
        "errors-only", "--report",
        help="Batch outcome report mode: errors-only (default) | full | jsonl | csv. "
             "Single-PID calls ignore this flag.",
    ),
    force: bool = typer.Option(False, "--force", "-f", help="Re-download even if cached"),
    label_only: bool = typer.Option(
        False, "--label-only", "-l", help="Download only the label file"
    ),
    here: bool = typer.Option(
        False, "--here", "-H",
        help="Download into current directory instead of planetarypy storage",
    ),
    folder: bool = typer.Option(
        False, "--folder", "-d",
        help="Print the local folder instead of file paths (composes with `cd`; single-PID only)",
    ),
):
    """Download one or more PDS products by ID.

    Examples:
        plp fetch mro.ctx.edr P02_001916_2221_XI_42N027W            # single
        plp fetch mro.ctx.edr P02_001916_2221_XI_42N027W P03_...    # batch (variadic)
        plp fetch mro.ctx.edr --pids-from my_targets.txt            # batch from file
        plp fetch mro.ctx.edr --pids-from -                          # batch from stdin
        plp fetch mro.hirise.edr ESP_075205_0930 --prefix   # obsid → all CCDs
        cd (plp fetch --folder mro.ctx.edr P02_001916_2221_XI_42N027W)
    """
    if key is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    from pathlib import Path

    pids = list(product_ids) if product_ids else []

    if pids_from is not None and pids:
        typer.echo(
            "Error: --pids-from is mutually exclusive with positional PIDs.",
            err=True,
        )
        raise typer.Exit(2)

    if pids_from is not None:
        from planetarypy.pds import read_pids_file
        try:
            pids = read_pids_file(
                pids_from, index_key=key, pid_key=pid_key,
                suffix=pid_suffix,
            )
        except FileNotFoundError as e:
            typer.echo(f"Error: {e}", err=True)
            raise typer.Exit(2)
        except (KeyError, ValueError) as e:
            typer.echo(f"Error: {e}", err=True)
            raise typer.Exit(2)
        if not pids:
            typer.echo(
                f"Error: no PIDs found in {pids_from} (file is empty, "
                "only comments, or the selected column has no values).",
                err=True,
            )
            raise typer.Exit(2)

    if not pids:
        typer.echo("Error: provide at least one PID (positional or --pids-from).", err=True)
        raise typer.Exit(2)

    if prefix:
        from planetarypy.pds import get_index, resolve_pids
        from planetarypy.pds.utils import _all_dotted_index_keys
        if key not in _all_dotted_index_keys():
            typer.echo(
                f"Error: --prefix requires {key!r} to be a registered PDS "
                "index, but it is not. Pass full product IDs instead.",
                err=True,
            )
            raise typer.Exit(2)
        df = get_index(key, allow_refresh=False)
        mapping = resolve_pids(key, pids, df, prefix=True)
        seen: set[str] = set()
        expanded = [
            full for p in pids for full in mapping.get(p, [])
            if not (full in seen or seen.add(full))
        ]
        missed = [p for p in pids if not mapping.get(p)]
        if missed:
            typer.echo(
                f"Warning: {len(missed)} input PID(s) matched nothing "
                f"(exact or prefix): {missed}", err=True,
            )
        if not expanded:
            typer.echo("Error: --prefix resolved no products.", err=True)
            raise typer.Exit(2)
        typer.echo(
            f"--prefix expanded {len(pids)} input(s) → {len(expanded)} "
            "product(s).", err=True,
        )
        pids = expanded

    # Single-PID path preserves the existing output contract: URL to stderr,
    # files (or folder) to stdout, so shell composition stays unchanged.
    if len(pids) == 1:
        from planetarypy.catalog import fetch_product
        product_id = pids[0]
        typer.echo(f"Resolving {key} / {product_id}...", err=True)
        try:
            downloaded = fetch_product(
                key, product_id,
                local_dir=Path.cwd() if here else None,
                label_only=label_only, force=force,
            )
            for url in downloaded.file_urls.values():
                typer.echo(f"URL: {url}", err=True)
            if folder:
                typer.echo(downloaded.local_dir)
            else:
                for f in downloaded.files:
                    typer.echo(f)
        except Exception as e:
            typer.echo(f"Error: {e}", err=True)
            raise typer.Exit(1)
        return

    # Batch path.
    if folder:
        typer.echo(
            "Error: --folder is only valid with a single PID (use --report "
            "for multi-PID output formats).", err=True,
        )
        raise typer.Exit(2)

    from planetarypy.catalog import OfflineError, fetch_products
    typer.echo(f"Fetching {len(pids)} products from {key} with {workers} workers...", err=True)
    try:
        results = fetch_products(
            key, pids,
            workers=workers,
            label_only=label_only, force=force,
            local_dir=Path.cwd() if here else None,
        )
    except OfflineError as e:
        typer.echo(f"Error: {e}", err=True)
        raise typer.Exit(1)

    exit_code = _emit_batch_report(results, report, label="Fetch")
    if exit_code != 0:
        raise typer.Exit(exit_code)


def _truncate_pid(pid: str, max_len: int = 60) -> str:
    """Middle-ellipsis truncation for PIDs that would otherwise wrap the
    report. Defaults to 60 so typical PIDs (25-30 chars) are untouched
    but pathological cases (whole CSV rows masquerading as PIDs) are
    tamed before they hit the terminal."""
    if len(pid) <= max_len:
        return pid
    keep = max_len - 1  # one slot for the ellipsis
    head = keep // 2
    tail = keep - head
    return f"{pid[:head]}…{pid[-tail:]}"


def _format_fail_block(pid: str, exc: BaseException) -> str:
    """Render a multi-line FAIL entry: truncated PID on its own line,
    error message indented and wrapped on the lines below."""
    import shutil
    import textwrap

    width = max(40, min(shutil.get_terminal_size((80, 24)).columns, 100))
    body = f"{type(exc).__name__}: {exc}"
    wrapped = textwrap.fill(
        body, width=width,
        initial_indent="      └ ",
        subsequent_indent="        ",
    )
    return f"FAIL  {_truncate_pid(pid)}\n{wrapped}"


def _emit_batch_report(results, mode: str, *, label: str = "Batch") -> int:
    """Print per-PID outcomes from a BatchFetchResult list, return exit code.

    Modes
    -----
    errors-only (default)
        One multi-line FAIL block per failed PID to stderr, blank-line
        separated; trailing summary to stderr. Stdout stays empty so the
        command composes cleanly when all PIDs succeed and the user just
        wants the side-effect (downloads on disk).
    full
        OK lines for successes (one each, stdout), FAIL blocks for
        failures (multi-line, stdout); trailing summary to stderr.
    jsonl
        One JSON object per PID to stdout (machine-readable).
    csv
        Header + one row per PID to stdout.

    Returns
    -------
    int
        ``0`` if all PIDs succeeded, ``1`` if any failed. Always returns
        ``0`` from ``jsonl`` and ``csv`` modes since those are intended
        for downstream parsing where exit-code carries less meaning than
        the per-row ``ok`` flag.
    """
    import json
    import sys

    n_failed = sum(1 for r in results if not r.ok)
    n_ok = len(results) - n_failed

    if mode == "errors-only":
        fail_blocks = [
            _format_fail_block(r.product_id, r.exception)
            for r in results if not r.ok
        ]
        if fail_blocks:
            # Leading + trailing blank line quarantines the report from
            # whatever came before (notably tqdm's progress bar, which
            # leaves the cursor mid-line and would otherwise collide
            # with our first FAIL header).
            typer.echo("\n" + "\n\n".join(fail_blocks) + "\n", err=True)
        typer.echo(
            f"{label} summary: {n_ok}/{len(results)} OK, {n_failed} failed.",
            err=True,
        )
        return 1 if n_failed else 0

    if mode == "full":
        lines = []
        for r in results:
            if r.ok:
                lines.append(f"OK    {_truncate_pid(r.product_id)}")
            else:
                lines.append(_format_fail_block(r.product_id, r.exception))
        # Leading + trailing blank line quarantines the report from
        # tqdm's progress bar above (cursor-mid-line) and the summary
        # below. Blank line BETWEEN entries for scannability.
        typer.echo("\n" + "\n\n".join(lines) + "\n")
        typer.echo(
            f"{label} summary: {n_ok}/{len(results)} OK, {n_failed} failed.",
            err=True,
        )
        return 1 if n_failed else 0

    if mode == "jsonl":
        for r in results:
            obj = {"product_id": r.product_id, "ok": r.ok}
            if r.ok and r.downloaded is not None:
                obj["files"] = [str(f) for f in r.downloaded.files]
            elif r.exception is not None:
                obj["error"] = f"{type(r.exception).__name__}: {r.exception}"
            typer.echo(json.dumps(obj))
        return 0

    if mode == "csv":
        import csv
        writer = csv.writer(sys.stdout)
        writer.writerow(["product_id", "ok", "error", "files"])
        for r in results:
            if r.ok and r.downloaded is not None:
                writer.writerow([
                    r.product_id, "true", "",
                    ";".join(str(f) for f in r.downloaded.files),
                ])
            else:
                err = (f"{type(r.exception).__name__}: {r.exception}"
                       if r.exception else "")
                writer.writerow([r.product_id, "false", err, ""])
        return 0

    typer.echo(
        f"Error: unknown --report mode: {mode!r}. "
        "Choose one of: errors-only, full, jsonl, csv.",
        err=True,
    )
    raise typer.Exit(2)


# ── HiRISE commands ─────────────────────────────────────────────────


# ── CTX commands ────────────────────────────────────────────────────


@app.command("open", rich_help_panel=_PANEL_INSPECT)
def open_cmd(
    ctx: typer.Context,
    path: Path = typer.Argument(
        None, help="Path to a local data product (PDS3 .LBL/.IMG, FITS, GeoTIFF, .cub)."
    ),
    show: bool = typer.Option(
        False, "--show", help="Display the default image object in a viewer window."
    ),
):
    """Open a data product and report what's inside.

    Examples:
        plp open P02_001916_2221_XI_42N027W.LBL
        plp open mycube.tif --show
    """
    if path is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    import planetarypy

    d = planetarypy.open(path)
    keys = getattr(d, "keys", None)
    if callable(keys):
        typer.echo(f"Opened {path.name} — objects: {list(d.keys())}")
    else:
        # Projected raster → xarray DataArray.
        typer.echo(
            f"Opened {path.name} — shape: {tuple(d.shape)}, dims: {tuple(d.dims)}"
        )
    if show and hasattr(d, "show"):
        d.show()


# ── search (PDS registry) ────────────────────────────────────────────

search_app = typer.Typer(
    help="PDS-wide product discovery via the NASA registry (optional 'search' extra).",
    no_args_is_help=True,
)
app.add_typer(search_app, name="search", rich_help_panel=_PANEL_DISCOVERY)


@search_app.command("products")
def search_products_cmd(
    ctx: typer.Context,
    target: str = typer.Option(None, "--target", help="Target LID, e.g. a planet."),
    instrument: str = typer.Option(None, "--instrument", help="Instrument LID."),
    instrument_host: str = typer.Option(
        None, "--instrument-host", help="Mission/host LID."
    ),
    processing_level: str = typer.Option(
        None, "--processing-level",
        help="raw | calibrated | derived | partially-processed | telemetry.",
    ),
    after: str = typer.Option(
        None, "--after", help="Observation ends after this ISO date."
    ),
    before: str = typer.Option(
        None, "--before", help="Observation starts before this ISO date."
    ),
    observationals: bool = typer.Option(
        False, "--observationals", help="Only observational products."
    ),
    query: str = typer.Option(None, "--query", "-q", help="Raw PDS API query clause."),
    fields: list[str] = typer.Option(
        None, "--fields", "-f", help="Registry property columns to show."
    ),
    limit: int = typer.Option(20, "--limit", "-n", help="Max products to return."),
):
    """Search the NASA PDS registry and print matching products.

    Examples:
        plp search products -q 'lid like "urn:nasa:pds:cassini_iss_saturn*"'
        plp search products --processing-level raw --observationals -n 5
    """
    if not any([target, instrument, instrument_host, processing_level,
                after, before, observationals, query]):
        typer.echo(ctx.get_help())
        raise typer.Exit()

    from rich.console import Console
    from rich.table import Table

    from planetarypy.search import search_products

    flds = _parse_columns(fields) if fields else [
        "pds:Identification_Area.pds:title"
    ]
    df = search_products(
        target=target, instrument=instrument, instrument_host=instrument_host,
        processing_level=processing_level, after=after, before=before,
        observationals=observationals, query=query, fields=flds, limit=limit,
    )
    if df.empty:
        typer.echo("No products matched.")
        return
    table = Table(
        title=f"PDS registry: {len(df)} products",
        header_style="bold magenta", pad_edge=False,
    )
    table.add_column("lidvid", overflow="fold")
    for col in df.columns:
        table.add_column(str(col), overflow="fold")
    for lidvid, row in df.iterrows():
        table.add_row(str(lidvid), *[str(v) if v is not None else "" for v in row])
    Console().print(table)


@search_app.command("get")
def search_get_cmd(
    ctx: typer.Context,
    lidvid: str = typer.Argument(None, help="Product LIDVID (or LID)."),
):
    """Show a single product's registry properties by LIDVID."""
    if lidvid is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()
    from planetarypy.search import get_product, product_file_urls

    props = get_product(lidvid)
    typer.echo(f"{lidvid}")
    for url in product_file_urls(props):
        typer.echo(f"  file: {url}")
    typer.echo(f"  ({len(props)} properties)")


@search_app.command(
    "at",
    # Let negative coordinates (e.g. lat -85, lon -120) be parsed as positional
    # arguments rather than mistaken for short option flags ("-8").
    context_settings={"ignore_unknown_options": True},
)
def search_at_cmd(
    ctx: typer.Context,
    body: str = typer.Argument(None, help="Body name (e.g. Mars) or full target LID."),
    lon: float = typer.Argument(None, help="Longitude, degrees (PDS cart convention)."),
    lat: float = typer.Argument(None, help="Latitude, degrees North."),
    radius: float = typer.Option(
        1.0, "--radius", "-r", help="Half-box size in degrees around the point."
    ),
    instrument: str = typer.Option(
        None, "--instrument", help="Restrict to this instrument LID."
    ),
    count_only: bool = typer.Option(
        False, "--count", help="Print only the number of matching products."
    ),
    limit: int = typer.Option(20, "--limit", "-n", help="Max products to list."),
):
    """What PDS data exists at a coordinate on a body.

    Spatial search of the NASA PDS registry by a bounding box around a point.
    BODY is a planet name (mapped to its target LID) or a full target LID.

    Examples:
        plp search at Mars 77.4 18.4              # ~Jezero crater
        plp search at Mars 77.4 18.4 -r 0.5 --count

    Note: only products whose archive populated ``cart:Bounding_Coordinates`` can
    match — common for derived/calibrated products, often missing for raw/EDR.
    """
    if body is None or lon is None or lat is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    from planetarypy import search as _search

    target = body if body.startswith("urn:") else (
        f"urn:nasa:pds:context:target:planet.{body.lower()}"
    )
    bbox = _search.bbox_from_point(lon, lat, radius)
    kw = dict(target=target, instrument=instrument, observationals=True, bbox=bbox)

    n = _search.count(**kw)
    typer.echo(
        f"{n} product(s) overlap {lat}°N {lon}°E ±{radius}° on "
        f"{body} (cart-indexed products only)", err=True,
    )
    if count_only:
        typer.echo(n)
        return
    if n == 0:
        return

    from rich.console import Console
    from rich.table import Table

    df = _search.search_products(
        **kw,
        fields=["ref_lid_instrument", "pds:Time_Coordinates.pds:start_date_time"],
        limit=limit,
    )
    table = Table(
        title=f"{body}: data at {lat}°N {lon}°E (showing {len(df)} of {n})",
        header_style="bold magenta", pad_edge=False,
    )
    table.add_column("lidvid", overflow="fold")
    table.add_column("instrument", overflow="fold")
    table.add_column("start_time")
    for lidvid, row in df.iterrows():
        instr = row.get("ref_lid_instrument")
        instr = str(instr).rsplit(":", 1)[-1] if instr is not None else ""
        start = row.get("pds:Time_Coordinates.pds:start_date_time") or ""
        table.add_row(str(lidvid), instr, str(start))
    Console().print(table)


@search_app.command("fetch", rich_help_panel=_PANEL_FETCH)
def search_fetch_cmd(
    ctx: typer.Context,
    lidvid: str = typer.Argument(None, help="Product LIDVID to download."),
    dest: Path = typer.Option(None, "--dest", help="Destination directory."),
):
    """Download all files (data + label) for a product by LIDVID."""
    if lidvid is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()
    from planetarypy.search import fetch_pds_product

    for path in fetch_pds_product(lidvid, dest=dest):
        typer.echo(str(path))


# ── psa (ESA Planetary Science Archive) ──────────────────────────────

psa_app = typer.Typer(
    help="Resolve & download ESA PSA products (Planetary Science Archive).",
    no_args_is_help=True,
)
app.add_typer(psa_app, name="psa", rich_help_panel=_PANEL_DISCOVERY)


@psa_app.command("resolve")
def psa_resolve_cmd(
    ctx: typer.Context,
    product_id: str = typer.Argument(
        None, help="PDS product id to resolve in the PSA."
    ),
    all_: bool = typer.Option(False, "--all", help="Show all matching granules."),
):
    """Resolve a product id to its ESA PSA download URL."""
    if product_id is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()
    from planetarypy.psa import resolve, resolve_all

    if all_:
        rows = resolve_all(product_id)
        if not rows:
            typer.echo(f"No PSA granule matches {product_id!r}.", err=True)
            return
        for r in rows:
            typer.echo(f"{r['granule_uid']}\n  {r['access_url']}")
        return
    url = resolve(product_id)
    if url is None:
        typer.echo(f"No PSA granule matches {product_id!r}.", err=True)
        raise typer.Exit(1)
    typer.echo(url)


@psa_app.command("fetch", rich_help_panel=_PANEL_FETCH)
def psa_fetch_cmd(
    ctx: typer.Context,
    product_id: str = typer.Argument(
        None, help="PDS product id to download from the PSA."
    ),
    dest: Path = typer.Option(
        None, "--dest", help="Storage root (default: {storage_root}/psa)."
    ),
    zip_bundle: bool = typer.Option(
        False, "--zip",
        help="Fetch the PSA product zip bundle instead of the direct file(s).",
    ),
    no_extract: bool = typer.Option(
        False, "--no-extract", help="With --zip: keep the zip; don't unpack."
    ),
):
    """Download an ESA PSA product by id.

    By default fetches the product's file(s) directly from the PSA FTP archive
    (no zip, no redundant volume manifest). Use --zip for the bundled zip.
    """
    if product_id is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()
    from planetarypy.psa import fetch_psa_product

    paths = fetch_psa_product(
        product_id, dest=dest, direct=not zip_bundle, extract=not no_extract
    )
    for path in paths:
        typer.echo(str(path))


def _render_df(df, title):
    from rich.console import Console
    from rich.table import Table

    table = Table(title=title, header_style="bold magenta", pad_edge=False)
    for col in df.columns:
        table.add_column(str(col), overflow="fold")
    for _, row in df.iterrows():
        table.add_row(*["" if v is None else str(v) for v in row])
    Console().print(table)


@psa_app.command("missions")
def psa_missions_cmd():
    """List the ESA PSA missions with their product counts (downloadable products)."""
    from planetarypy.psa import missions

    _render_df(missions(), "PSA missions")


@psa_app.command("instruments")
def psa_instruments_cmd(
    mission: str = typer.Argument(
        None, help="Optional mission filter, e.g. 'Mars Express' or 'Rosetta'."
    ),
):
    """List ESA PSA instruments (optionally for one mission) with product counts."""
    from planetarypy.psa import instruments

    df = instruments(mission)
    title = f"PSA instruments — {mission}" if mission else "PSA instruments"
    _render_df(df, title)


@psa_app.command("datasets")
def psa_datasets_cmd(
    ctx: typer.Context,
    mission: str = typer.Argument(None, help="PSA mission, e.g. 'Mars Express'."),
    instrument: str = typer.Argument(None, help="Optional PSA instrument, e.g. 'ASPERA'."),
):
    """List PSA datasets (PDS3 data sets / PDS4 collections) for a mission."""
    if mission is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()
    from planetarypy.psa import datasets

    df = datasets(mission, instrument)
    if df.empty:
        typer.echo(f"No PSA datasets for {mission!r}.", err=True)
        return
    title = f"PSA datasets — {mission}" + (f" / {instrument}" if instrument else "")
    _render_df(df, title)


@psa_app.command("examples")
def psa_examples_cmd(
    ctx: typer.Context,
    key: str = typer.Argument(
        None,
        help="PSA dataset (from `psa datasets`) or catalog key "
             "'mission.instrument.product_type'.",
    ),
    n: int = typer.Option(5, "-n", "--number", help="How many examples to show."),
):
    """List example PSA products for a dataset or catalog product type."""
    if key is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()
    from planetarypy.psa import examples

    df = examples(key, n=n)
    if df.empty:
        typer.echo(
            f"No PSA examples for {key!r}. List datasets with "
            "`plp psa datasets <mission> [instrument]`.",
            err=True,
        )
        return
    _render_df(df[["product_id", "access_url"]], f"PSA examples — {key}")


@psa_app.command("geometry", rich_help_panel=_PANEL_DISCOVERY)
def psa_geometry_cmd(
    ctx: typer.Context,
    dataset: str = typer.Argument(
        None, help="PSA dataset id (group or member), from `plp psa datasets`."
    ),
    columns: list[str] = typer.Option(
        None, "--columns", "-c", help="Columns to show (comma-sep or repeated)."
    ),
    head: int = typer.Option(10, "--head", "-n", help="Rows to preview."),
    pids: bool = typer.Option(
        False, "--pids", help="Print unique PRODUCT_IDs (one per line) instead."
    ),
    no_aggregate: bool = typer.Option(
        False, "--no-aggregate", help="Only this dataset, not base + EXT volumes."
    ),
    force: bool = typer.Option(False, "--force", help="Rebuild the parquet cache."),
):
    """Build/preview a PSA dataset's geometry index for product discovery.

    Parses the per-dataset PDS3 geometry table(s) (incidence, Ls, lat/lon, pixel
    scale, …) into one filterable table, aggregating base + EXT volumes by
    default. Use the Python API (`planetarypy.psa.geometry_index`) for filtering;
    `--pids` dumps the unique PRODUCT_IDs for piping into a fetch.
    """
    if dataset is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()
    from planetarypy.psa import geometry_index

    df = geometry_index(dataset, aggregate=not no_aggregate, force=force)
    if df.empty:
        typer.echo(f"No geometry index for {dataset!r}.", err=True)
        return
    if pids and "PRODUCT_ID" in df.columns:
        for pid in sorted(df["PRODUCT_ID"].dropna().unique()):
            typer.echo(pid)
        return
    cols = _parse_columns(columns)
    view = df[cols] if cols else df
    typer.echo(f"{df.shape[0]} rows × {df.shape[1]} cols", err=True)
    _render_df(view.head(head), f"PSA geometry — {dataset}")


# ── catalog ──────────────────────────────────────────────────────────

catalog_app = typer.Typer(help="PDS catalog management.", no_args_is_help=True)
app.add_typer(catalog_app, name="catalog", rich_help_panel=_PANEL_DISCOVERY)


@catalog_app.command("build")
def catalog_build(
    force: bool = typer.Option(False, "--force", help="Force rebuild from scratch"),
    validate_urls: bool = typer.Option(
        False, "--validate-urls", help="Run URL validation after build"
    ),
):
    """Build the PDS catalog database from pdr-tests definitions."""
    from planetarypy.catalog import build_catalog

    from rich.console import Console
    from rich.table import Table

    console = Console()
    typer.echo("Building PDS catalog...", err=True)
    stats = build_catalog(force=force)

    table = Table(title="PDS catalog", title_style="bold", header_style="bold magenta")
    table.add_column("item", style="cyan", no_wrap=True)
    table.add_column("count", justify="right")
    for label, name in (("instruments", "instruments"),
                        ("product types", "product_types"),
                        ("products", "products")):
        value = stats.get(name, "?")
        table.add_row(label, f"{value:,}" if isinstance(value, int) else str(value))
    ambiguous = stats.get("ambiguous") or []
    table.add_row("ambiguous mappings", str(len(ambiguous)))
    console.print(table)
    if ambiguous:
        typer.echo(f"Ambiguous: {', '.join(ambiguous)}")

    if validate_urls:
        from planetarypy.catalog._validation import validate_urls as do_validate
        from planetarypy.config import config

        typer.echo("\nValidating URLs...", err=True)
        counts = do_validate(config.storage_root)
        if isinstance(counts, dict):
            vtable = Table(title="URL validation", title_style="bold",
                           header_style="bold magenta")
            vtable.add_column("result", style="cyan", no_wrap=True)
            vtable.add_column("count", justify="right")
            for result, n in counts.items():
                vtable.add_row(str(result), f"{n:,}" if isinstance(n, int) else str(n))
            console.print(vtable)
        else:
            typer.echo(f"URL validation: {counts}")


# ── catalog: browsing helpers + cross-reference to INDEX_REGISTRY ───


def _complete_index_key(incomplete: str) -> list[str]:
    """Segment-aware matcher for registered dotted PDS index keys.

    Prefix match on the whole key wins (so ``mro.<TAB>`` keeps working
    the obvious way). When that produces nothing, falls back to a
    case-insensitive *segment* prefix match — typing ``ctx<TAB>`` or
    ``CTX<TAB>`` then yields ``mro.ctx.edr`` / ``mro.ctx.calib`` because
    the middle dot-segment starts with the incomplete text. Either
    mission, instrument, or indexname alone is enough to drive the
    completion without having to remember the full path.

    This is the testable logic. Wire it into a typer.Argument via
    :func:`_shell_complete_index_key` (the Click-compatible adapter).
    """
    try:
        from planetarypy.pds.utils import _all_dotted_index_keys
        keys = _all_dotted_index_keys()
        matched = [k for k in keys if k.startswith(incomplete)]
        if not matched and incomplete:
            inc = incomplete.lower()
            matched = [
                k for k in keys
                if any(seg.lower().startswith(inc) for seg in k.split("."))
            ]
        return matched
    except Exception:
        return []


def _shell_complete_index_key(ctx, param, incomplete: str) -> list[str]:
    """Click ``shell_complete=`` adapter for :func:`_complete_index_key`.

    Wired via Click's native ``shell_complete=`` kwarg rather than
    Typer's ``autocompletion=`` because Typer's wrapper filters
    candidates via ``value.startswith(incomplete)`` (see
    ``typer/core.py``'s ``_typer_param_setup_autocompletion_compat``),
    which silently drops every segment-prefix candidate — the whole
    point of this completer. Click's ``shell_complete=`` bypasses that
    filter so ``ctx<TAB>`` can actually return ``mro.ctx.edr``.

    Typer emits a ``DeprecationWarning`` about ``shell_complete=`` going
    away in a future version. If/when that lands, the fix is either
    (a) revert to prefix-only completion under Typer's ``autocompletion=``,
    or (b) file an upstream issue asking for a filter opt-out flag.
    """
    return _complete_index_key(incomplete)


def _fetchable_sets():
    """Return three sets covering which catalog entries are fetchable.

    A catalog (mission, instrument, product_key) triple is "fetchable"
    when ``INDEX_REGISTRY`` has an entry for it — meaning ``plp fetch``
    can resolve a product through the registered cumulative index.
    """
    from planetarypy.catalog._index_resolver import INDEX_REGISTRY
    triples = set(INDEX_REGISTRY.keys())
    return {
        "products": triples,
        "instruments": {(m, i) for (m, i, _) in triples},
        "missions": {m for (m, _, _) in triples},
    }


def _catalog_show_mission(mission: str, fetchable):
    from rich.console import Console
    from rich.table import Table

    from planetarypy.catalog import list_instruments
    from planetarypy.catalog._index_resolver import INDEX_REGISTRY
    from planetarypy.pds.utils import _all_dotted_index_keys

    instruments = list_instruments(mission)
    if not instruments:
        typer.echo(f"Unknown mission: {mission!r}", err=True)
        raise typer.Exit(1)

    # Pre-compute the registered indexes per instrument (from the static
    # index URL config), so we can distinguish three states for each
    # instrument: no index at all / indexed-but-no-fetch-resolver / fetchable.
    indexes_by_inst: dict[str, list[str]] = {}
    for k in _all_dotted_index_keys():
        m, i, idx = k.split(".", 2)
        if m == mission:
            indexes_by_inst.setdefault(i, []).append(idx)

    table = Table(
        title=f"{mission} instruments",
        title_style="bold",
        header_style="bold magenta",
        pad_edge=False,
    )
    table.add_column("instrument", style="cyan", no_wrap=True)
    table.add_column("registered indexes", overflow="fold")
    table.add_column("fetchable product types", overflow="fold")

    for inst in instruments:
        idx_names = sorted(indexes_by_inst.get(inst, []))
        fetch_keys = sorted(
            f"{p} → {cfg.index_key}"
            for (m, i, p), cfg in INDEX_REGISTRY.items()
            if (m, i) == (mission, inst)
        )
        if fetch_keys:
            fetch_cell = "\n".join(fetch_keys)
        elif idx_names:
            fetch_cell = "(no fetch resolver)"
        else:
            fetch_cell = ""
        table.add_row(inst, ", ".join(idx_names), fetch_cell)
    Console().print(table)


def _catalog_show_instrument(mission: str, instrument: str, fetchable):
    from rich.console import Console
    from rich.table import Table

    from planetarypy.catalog import list_products
    from planetarypy.catalog._index_resolver import INDEX_REGISTRY

    products = list_products(f"{mission}.{instrument}")
    if not products:
        typer.echo(f"Unknown mission.instrument: {mission!r}.{instrument!r}", err=True)
        raise typer.Exit(1)

    # `list_products` returns normalized_type names; the registry is keyed by
    # raw product_key. Show both perspectives.
    table = Table(
        title=f"{mission}.{instrument} product types",
        title_style="bold",
        header_style="bold magenta",
        pad_edge=False,
    )
    table.add_column("normalized type", style="cyan")
    table.add_column("registered fetchable variants", overflow="fold")

    by_type: dict[str, list[str]] = {}
    for (m, i, p), cfg in INDEX_REGISTRY.items():
        if (m, i) != (mission, instrument):
            continue
        # Best-effort: use the first prefix segment of product_key as the type.
        norm = p.split("_", 1)[0].lower()
        by_type.setdefault(norm, []).append(f"{p} → {cfg.index_key}")

    for ptype in products:
        variants = by_type.get(ptype, [])
        table.add_row(ptype, "\n".join(variants))
    # Surface any registry entries whose product_key didn't map to a normalized type.
    for ptype, variants in by_type.items():
        if ptype not in products:
            table.add_row(ptype + " (extra)", "\n".join(variants))
    Console().print(table)


@catalog_app.command("list")
def catalog_list(
    key: str = typer.Argument(
        None,
        help="Optional dotted key: 'mission' or 'mission.instrument'. "
             "Omit to list missions.",
    ),
):
    """Browse the pdr-tests catalog inventory.

    Examples:
        plp catalog list                       # all missions
        plp catalog list cassini               # cassini instruments
        plp catalog list cassini.iss           # cassini.iss product types
    """
    from rich.console import Console
    from rich.table import Table

    fetchable = _fetchable_sets()

    if key is None:
        from planetarypy.catalog import list_missions, summary

        summary_df = summary().set_index("mission")
        missions = list_missions()
        table = Table(
            title=f"PDS catalog — {len(missions)} missions",
            title_style="bold",
            header_style="bold magenta",
            pad_edge=False,
        )
        table.add_column("mission", style="cyan", no_wrap=True)
        table.add_column("instruments", justify="right")
        table.add_column("product types", justify="right")
        table.add_column("products", justify="right")
        table.add_column("fetchable", justify="center")
        for m in missions:
            row = summary_df.loc[m] if m in summary_df.index else None
            instr_n = int(row["instruments"]) if row is not None else 0
            ptype_n = int(row["product_types"]) if row is not None else 0
            prod_n = int(row["products"]) if row is not None else 0
            mark = "✓" if m in fetchable["missions"] else ""
            table.add_row(m, str(instr_n), str(ptype_n), str(prod_n), mark)
        Console().print(table)
        return

    parts = key.split(".")
    if len(parts) == 1:
        _catalog_show_mission(parts[0], fetchable)
    elif len(parts) == 2:
        _catalog_show_instrument(parts[0], parts[1], fetchable)
    else:
        typer.echo(
            f"Too many dotted parts in {key!r}. Use 'plp catalog show <key>' "
            "for product-type detail.",
            err=True,
        )
        raise typer.Exit(1)


@catalog_app.command("show")
def catalog_show(
    key: str = typer.Argument(
        ...,
        help="Dotted key 'mission.instrument.product_key' for full detail.",
    ),
):
    """Show full catalog + INDEX_REGISTRY info for a single product type."""
    from rich.console import Console
    from rich.table import Table

    from planetarypy.catalog._index_resolver import INDEX_REGISTRY

    parts = key.split(".")
    if len(parts) != 3:
        typer.echo(
            f"Expected 'mission.instrument.product_key', got {key!r}.",
            err=True,
        )
        raise typer.Exit(1)
    mission, instrument, product_key = parts

    cfg = INDEX_REGISTRY.get((mission, instrument, product_key))

    table = Table(
        title=f"{key}",
        title_style="bold",
        header_style="bold magenta",
        show_header=False,
        pad_edge=False,
    )
    table.add_column("field", style="cyan", no_wrap=True)
    table.add_column("value", overflow="fold")
    table.add_row("mission", mission)
    table.add_row("instrument", instrument)
    table.add_row("product_key", product_key)

    if cfg is None:
        table.add_row("fetchable", "no — no INDEX_REGISTRY entry")
    else:
        table.add_row("fetchable", "yes")
        table.add_row("  index_key", cfg.index_key)
        if cfg.archive_url:
            table.add_row("  archive_url", cfg.archive_url)
        if cfg.seti_volume_group:
            table.add_row("  seti_volume_group", cfg.seti_volume_group)
        if cfg.extra_index_keys:
            table.add_row("  extra_index_keys", ", ".join(cfg.extra_index_keys))
        table.add_row("  product_id_col", cfg.product_id_col)
        if cfg.completion_id_col:
            table.add_row("  completion_id_col", cfg.completion_id_col)
        if cfg.pid_strip_prefix_re:
            table.add_row("  pid_strip_prefix_re", cfg.pid_strip_prefix_re)

    # Sample-products count from catalog DB (best-effort; may not be built yet)
    try:
        from planetarypy.catalog import example_products
        df = example_products(mission, instrument, product_key)
        table.add_row("catalog sample products", str(len(df)))
    except Exception:
        pass

    Console().print(table)


@catalog_app.command("search")
def catalog_search(
    query: str = typer.Argument(..., help="Substring to search across catalog fields."),
):
    """Search the catalog (mission/instrument/product_key/product_id)."""
    from rich.console import Console
    from rich.table import Table

    from planetarypy.catalog import search

    df = search(query)
    if df.empty:
        typer.echo(f"No catalog entries match {query!r}.")
        return

    table = Table(
        title=f"Catalog search: {query!r}  ({len(df)} hits)",
        title_style="bold",
        header_style="bold magenta",
        pad_edge=False,
    )
    for col in df.columns:
        table.add_column(str(col), overflow="fold")
    for _, row in df.iterrows():
        table.add_row(*[str(v) if v is not None else "" for v in row])
    Console().print(table)


@catalog_app.command("samples")
def catalog_samples(
    key: str = typer.Argument(
        ...,
        help="Dotted catalog key 'mission.instrument.product_key'.",
    ),
    phase: str = typer.Option(
        None, "--phase",
        help="Filter to one mission phase (e.g. 'saturn', 'cruise').",
    ),
    limit: int = typer.Option(
        20, "--limit", "-n",
        help="Cap rows printed (use 0 for all).",
    ),
):
    """Print the sample products in the catalog DB for a product type.

    Wraps ``planetarypy.catalog.example_products()``. Useful to inspect
    what's actually catalogued for a given product type, especially for
    archives without a registered fetch resolver where these samples
    are the only available products.
    """
    from rich.console import Console
    from rich.table import Table

    from planetarypy.catalog import example_products

    parts = key.split(".")
    if len(parts) != 3:
        typer.echo(
            f"Expected 'mission.instrument.product_key', got {key!r}.",
            err=True,
        )
        raise typer.Exit(1)

    df = example_products(key, phase=phase)
    if df.empty:
        typer.echo(f"No catalog samples for {key!r}"
                   + (f" (phase={phase!r})" if phase else "") + ".")
        return

    shown = df if limit == 0 else df.head(limit)
    title = f"Catalog samples: {key}"
    if phase:
        title += f"  phase={phase!r}"
    title += f"  ({len(shown)}/{len(df)} rows)"

    table = Table(title=title, title_style="bold",
                  header_style="bold magenta", pad_edge=False)
    for col in shown.columns:
        table.add_column(str(col), overflow="fold")
    for _, row in shown.iterrows():
        table.add_row(*[str(v) if v is not None else "" for v in row])
    Console().print(table)


@catalog_app.command("summary")
def catalog_summary():
    """Per-mission counts of instruments, product types, and products."""
    from rich.console import Console
    from rich.table import Table

    from planetarypy.catalog import summary

    df = summary()
    table = Table(title="Catalog summary", title_style="bold",
                  header_style="bold magenta", pad_edge=False)
    for col in df.columns:
        table.add_column(str(col),
                         justify="right" if col != "mission" else "left",
                         style="cyan" if col == "mission" else None,
                         no_wrap=(col == "mission"))
    for _, row in df.iterrows():
        table.add_row(*[str(v) for v in row])
    Console().print(table)


@catalog_app.command("ambiguous")
def catalog_ambiguous():
    """List instruments whose mission/instrument mapping is ambiguous."""
    from rich.console import Console
    from rich.table import Table

    from planetarypy.catalog import ambiguous_mappings

    df = ambiguous_mappings()
    if df.empty:
        typer.echo("No ambiguous mappings.")
        return
    table = Table(title=f"Ambiguous mappings ({len(df)})",
                  title_style="bold", header_style="bold magenta", pad_edge=False)
    for col in df.columns:
        table.add_column(str(col), overflow="fold")
    for _, row in df.iterrows():
        table.add_row(*[str(v) for v in row])
    Console().print(table)


# ── indexes: registered PDS index browse ─────────────────────────────

indexes_app = typer.Typer(
    help="Browse and manage registered PDS indexes.", no_args_is_help=True,
)
app.add_typer(indexes_app, name="indexes", rich_help_panel=_PANEL_DISCOVERY)


def _render_index_tree(keys: list[str]) -> None:
    """Rich tree of missions → instruments → indexes, with counts per branch."""
    from collections import defaultdict

    from rich.console import Console
    from rich.tree import Tree

    if not keys:
        typer.echo("No indexes found for the given filters.")
        return
    nested: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    for k in keys:
        mission, instrument, index = k.split(".", 2)
        nested[mission][instrument].append(index)

    root = Tree(f"[bold]PDS indexes[/bold] ({len(keys)})")
    for mission in sorted(nested):
        n = sum(len(v) for v in nested[mission].values())
        m_node = root.add(f"[bold cyan]{mission}[/bold cyan] ({n})")
        for instrument in sorted(nested[mission]):
            indexes = sorted(nested[mission][instrument])
            i_node = m_node.add(f"[green]{instrument}[/green] ({len(indexes)})")
            for index in indexes:
                i_node.add(f"{index}  [dim]{mission}.{instrument}.{index}[/dim]")
    Console().print(root)


@indexes_app.command("list")
def indexes_list(
    key: str = typer.Argument(
        None,
        help="Optional dotted key: 'mission' or 'mission.instrument'. "
             "Omit to list missions.",
    ),
    tree: bool = typer.Option(
        False, "--tree",
        help="Render as a tree (mirrors planetarypy.pds.print_available_indexes).",
    ),
):
    """Browse the registered PDS indexes (the operational fetch surface).

    Examples:
        plp indexes list                     # all missions, summary table
        plp indexes list cassini             # cassini instruments
        plp indexes list cassini.iss         # cassini.iss indexes (with cache status)
        plp indexes list --tree              # full tree (legacy print_available_indexes)
    """
    from rich.console import Console
    from rich.table import Table

    from planetarypy.pds import print_available_indexes
    from planetarypy.pds.utils import _all_dotted_index_keys

    parts = key.split(".") if key else []
    if len(parts) > 2:
        typer.echo(
            f"Too many dotted parts in {key!r}. Use 'plp indexes info <key>' "
            "for single-index detail.",
            err=True,
        )
        raise typer.Exit(1)

    if tree:
        _render_index_tree(print_available_indexes(
            filter_mission=parts[0] if parts else None,
            filter_instrument=parts[1] if len(parts) == 2 else None,
            keys_only=True,
        ))
        return

    all_keys = _all_dotted_index_keys()

    if not parts:
        # Mission summary
        from collections import defaultdict
        by_mission: dict[str, dict[str, list[str]]] = defaultdict(
            lambda: defaultdict(list)
        )
        for k in all_keys:
            m, i, idx = k.split(".", 2)
            by_mission[m][i].append(idx)

        table = Table(
            title=f"Registered PDS indexes — {len(by_mission)} missions, "
                  f"{len(all_keys)} indexes",
            title_style="bold",
            header_style="bold magenta",
            pad_edge=False,
        )
        table.add_column("mission", style="cyan", no_wrap=True)
        table.add_column("instruments", justify="right")
        table.add_column("indexes", justify="right")
        table.add_column("breakdown", overflow="fold")
        for m in sorted(by_mission):
            instruments = by_mission[m]
            breakdown = ", ".join(
                f"{i} ({len(instruments[i])})" for i in sorted(instruments)
            )
            n_indexes = sum(len(v) for v in instruments.values())
            table.add_row(m, str(len(instruments)), str(n_indexes), breakdown)
        Console().print(table)
        return

    if len(parts) == 1:
        mission = parts[0]
        from collections import defaultdict
        by_instrument: dict[str, list[str]] = defaultdict(list)
        for k in all_keys:
            m, i, idx = k.split(".", 2)
            if m == mission:
                by_instrument[i].append(idx)
        if not by_instrument:
            typer.echo(f"No registered indexes for mission {mission!r}.", err=True)
            raise typer.Exit(1)

        table = Table(
            title=f"{mission} — registered indexes",
            title_style="bold",
            header_style="bold magenta",
            pad_edge=False,
        )
        table.add_column("instrument", style="cyan", no_wrap=True)
        table.add_column("indexes", justify="right")
        table.add_column("names", overflow="fold")
        for i in sorted(by_instrument):
            names = sorted(by_instrument[i])
            table.add_row(i, str(len(names)), ", ".join(names))
        Console().print(table)
        return

    # mission.instrument: per-index table with cache + catalog x-ref
    from planetarypy.catalog._index_resolver import INDEX_REGISTRY
    from planetarypy.pds import Index

    mission, instrument = parts
    matching = sorted(
        k for k in all_keys
        if k.startswith(f"{mission}.{instrument}.")
    )
    if not matching:
        typer.echo(
            f"No registered indexes for {mission!r}.{instrument!r}.", err=True
        )
        raise typer.Exit(1)

    catalog_xref: dict[str, list[str]] = {}
    for (m, i, p), cfg in INDEX_REGISTRY.items():
        catalog_xref.setdefault(cfg.index_key, []).append(f"{m}.{i}.{p}")

    table = Table(
        title=f"{mission}.{instrument} — registered indexes",
        title_style="bold",
        header_style="bold magenta",
        pad_edge=False,
    )
    table.add_column("index_key", style="cyan", no_wrap=True)
    table.add_column("cached", justify="center")
    table.add_column("size", justify="right")
    table.add_column("catalog entry", overflow="fold")
    for k in matching:
        try:
            idx = Index(k)
            parq = idx.local_parq_path
            if parq.is_file():
                cached = "✓"
                size = f"{parq.stat().st_size / 1e6:.1f} MB"
            else:
                cached = ""
                size = ""
        except Exception:
            cached = "?"
            size = ""
        xref = ", ".join(catalog_xref.get(k, []))
        table.add_row(k, cached, size, xref)
    Console().print(table)


@indexes_app.command("peek")
def indexes_peek(
    ctx: typer.Context,
    key: str = typer.Argument(
        None, help="Dotted index key, e.g. cassini.cda.index",
        shell_complete=_shell_complete_index_key,
    ),
    rows: int = typer.Option(
        3, "--rows", "-n",
        help="Number of random rows to show (default 3).",
    ),
    columns: list[str] = typer.Option(
        None, "--columns", "-c",
        help="Column projection. Repeatable AND comma-separated: "
             "'-c PRODUCT_ID -c IMAGE_TIME' is equivalent to "
             "'--columns PRODUCT_ID,IMAGE_TIME'. Default keeps every column.",
    ),
):
    """Inspect a registered PDS index: shape, column names, a few random rows.

    Useful when an index has a non-standard schema (e.g. cassini.cda.index
    has FILE_SPECIFICATION_NAME / DATA_SET_ID instead of the usual
    PRODUCT_ID column) and you want to see what's actually there before
    deciding which column to use as the product identifier.

    Output is transposed (one row of the index per column of the table)
    so it stays readable whether the index has 4 columns or 71.
    """
    if key is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    from planetarypy.pds import get_index
    _require_index_key(key)

    full = get_index(key, allow_refresh=False)
    try:
        df = get_index(key, allow_refresh=False,
                       columns=_parse_columns(columns))
    except KeyError as e:
        typer.echo(f"Error: {e}", err=True)
        raise typer.Exit(2)
    n = max(0, min(rows, len(df)))
    sample = df.sample(n=n) if n > 0 else df.head(0)
    _render_index_rows(key, sample, total_rows=len(full),
                       total_cols=len(df.columns),
                       label=f"showing {n} random")


def pd_isna(v):
    """Lazy-import-friendly NaN check for index-display commands."""
    import pandas as pd
    try:
        return bool(pd.isna(v))
    except (TypeError, ValueError):
        return False


# Common time-column names PDS missions use for chronological ordering.
# Tried in order — first match wins. Per-mission overrides could land
# here as a registry if a real-world index needs one we don't catch.
_INDEX_TIME_COLUMNS: tuple[str, ...] = (
    "START_TIME",
    "OBSERVATION_TIME",
    "IMAGE_TIME",
    "TIME",
)


def _find_time_column(df) -> str | None:
    """Return the first ``_INDEX_TIME_COLUMNS`` member present in ``df``,
    or ``None`` if none is."""
    for col in _INDEX_TIME_COLUMNS:
        if col in df.columns:
            return col
    return None


def _render_index_rows(key: str, subset, *, total_rows: int,
                       total_cols: int, label: str) -> None:
    """Render a transposed Rich table of an index-row subset.

    Shared between ``plp indexes peek`` and ``plp indexes last`` so both
    commands present rows the same way (field-name column on the left,
    one row of the index per output column on the right).
    """
    from rich.console import Console
    from rich.table import Table

    n = len(subset)
    table = Table(
        title=f"{key} — {total_rows:,} rows × {total_cols} cols  ({label})",
        title_style="bold",
        header_style="bold magenta",
        pad_edge=False,
    )
    table.add_column("field", style="cyan", no_wrap=True)
    for i in range(n):
        table.add_column(f"row {i + 1}", overflow="fold")
    for col in subset.columns:
        values = [
            "" if pd_isna(subset[col].iloc[i]) else str(subset[col].iloc[i])
            for i in range(n)
        ]
        table.add_row(str(col), *values)
    Console().print(table)


@indexes_app.command("last")
def indexes_last(
    ctx: typer.Context,
    key: str = typer.Argument(
        None, help="Dotted index key, e.g. mro.ctx.edr",
        shell_complete=_shell_complete_index_key,
    ),
    rows: int = typer.Option(
        3, "--rows", "-n",
        help="Number of trailing rows to show (default 3).",
    ),
    sort: bool = typer.Option(
        False, "--sort", "-s",
        help="Sort by a time column before taking the last rows. "
             "Auto-detects START_TIME / OBSERVATION_TIME / IMAGE_TIME / TIME.",
    ),
    columns: list[str] = typer.Option(
        None, "--columns", "-c",
        help="Column projection. Repeatable AND comma-separated: "
             "'-c PRODUCT_ID -c IMAGE_TIME' is equivalent to "
             "'--columns PRODUCT_ID,IMAGE_TIME'. Applied AFTER --sort so "
             "the time column can drive sorting even if you project it away.",
    ),
):
    """Show the last entries of a registered PDS index, transposed.

    Default order is file order (most PDS indexes are appended
    chronologically so the last row IS the newest). Pass ``--sort`` to
    actually sort by a time column when one is present — useful when
    the index file isn't chronologically ordered.

    The output format matches ``plp indexes peek`` so columns line up
    the same way; only the row selection differs.
    """
    if key is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    from planetarypy.pds import get_index
    _require_index_key(key)

    df = get_index(key, allow_refresh=False)
    total_rows = len(df)
    n = max(0, min(rows, total_rows))

    label_parts = [f"last {n}"]
    if sort:
        time_col = _find_time_column(df)
        if time_col is None:
            typer.echo(
                f"--sort: no time column found in {key!r}. "
                f"Tried: {', '.join(_INDEX_TIME_COLUMNS)}. "
                "Falling back to file order.",
                err=True,
            )
        else:
            df = df.sort_values(time_col)
            label_parts.append(f"by {time_col}")

    subset = df.tail(n) if n > 0 else df.head(0)

    # Column projection applied AFTER sort so --sort can still use a
    # time column that the user is projecting away from the display.
    col_spec = _parse_columns(columns)
    if col_spec is not None:
        missing = [c for c in col_spec if c not in subset.columns]
        if missing:
            typer.echo(
                f"Error: unknown column(s) {missing!r} in {key!r}. "
                f"Available: {list(subset.columns)!r}",
                err=True,
            )
            raise typer.Exit(2)
        subset = subset[col_spec]

    _render_index_rows(key, subset, total_rows=total_rows,
                       total_cols=len(subset.columns),
                       label=", ".join(label_parts))


def _render_value_counts(key: str, column: str, series, *, total: int,
                         top: int, dropna: bool) -> None:
    """Print a value-frequency table for one column.

    A bold header line with the total and distinct counts, then a Rich table
    of value, count (comma-grouped) and percent-of-total. ``top <= 0`` shows
    every distinct value.
    """
    from rich.console import Console
    from rich.table import Table

    vc = series.value_counts(dropna=dropna)
    n_distinct = series.nunique(dropna=True)
    shown = vc if top <= 0 else vc.head(top)
    console = Console()

    console.print(f"[bold]{key}.{column}[/bold] — {total:,} rows, {n_distinct:,} distinct values",
                  highlight=False)
    if top > 0 and len(vc) > top:
        console.print(f"(showing top {top})", highlight=False)

    if len(shown) == 0:
        typer.echo("(no values)")
        return

    table = Table(header_style="bold magenta")
    table.add_column("value", style="cyan", overflow="fold")
    table.add_column("count", justify="right")
    table.add_column("percent", justify="right")
    for value, count in shown.items():
        label = "NaN" if pd_isna(value) else str(value)
        pct = 100.0 * int(count) / total if total else 0.0
        if 0 < pct < 0.1:
            pct_text = "<0.1%"
        elif 99.9 < pct < 100:
            pct_text = ">99.9%"
        else:
            pct_text = f"{pct:.1f}%"
        table.add_row(label, f"{int(count):,}", pct_text)
    console.print(table)


@indexes_app.command("counts")
def indexes_counts(
    ctx: typer.Context,
    key: str = typer.Argument(
        None, help="Dotted index key, e.g. mro.ctx.edr",
        shell_complete=_shell_complete_index_key,
    ),
    column: str = typer.Argument(
        None, help="Column to tabulate. For several columns use --columns.",
    ),
    columns: list[str] = typer.Option(
        None, "--columns", "-c",
        help="Tabulate several columns (one block each). Repeatable AND "
             "comma-separated: '-c TARGET_NAME -c MISSION_PHASE_NAME' is "
             "equivalent to '--columns TARGET_NAME,MISSION_PHASE_NAME'.",
    ),
    top: int = typer.Option(
        10, "--top", "-t",
        help="Show the N most frequent values (default 10). Use 0 for all.",
    ),
    dropna: bool = typer.Option(
        False, "--dropna",
        help="Exclude missing (NaN) values from the counts.",
    ),
):
    """Tabulate value frequencies for one or more index columns.

    A quick ``pandas.value_counts`` view: how many rows carry each distinct
    value of a column, with percent-of-total. Handy for categorical columns
    (TARGET_NAME, MISSION_PHASE_NAME, INSTRUMENT_MODE_ID) where you want the
    lay of the land before filtering.

    Examples:
        plp indexes counts mro.ctx.edr TARGET_NAME
        plp indexes counts mro.ctx.edr MISSION_PHASE_NAME --top 0
        plp indexes counts mro.ctx.edr -c TARGET_NAME,MISSION_PHASE_NAME
    """
    if key is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    from planetarypy.pds import get_index
    _require_index_key(key)

    col_list: list[str] = []
    if column:
        col_list.append(column)
    parsed = _parse_columns(columns)
    if parsed:
        col_list.extend(parsed)
    seen: set[str] = set()
    col_list = [c for c in col_list if not (c in seen or seen.add(c))]
    if not col_list:
        typer.echo(
            "Specify a column (positional) or --columns COL[,COL...].",
            err=True,
        )
        raise typer.Exit(2)

    df = get_index(key, allow_refresh=False)
    missing = [c for c in col_list if c not in df.columns]
    if missing:
        typer.echo(
            f"Error: unknown column(s) {missing!r} in {key!r}. "
            f"Available: {list(df.columns)!r}",
            err=True,
        )
        raise typer.Exit(2)

    total = len(df)
    for i, col in enumerate(col_list):
        if i:
            typer.echo("")
        _render_value_counts(key, col, df[col], total=total, top=top,
                             dropna=dropna)


@indexes_app.command("select")
def indexes_select(
    ctx: typer.Context,
    key: str = typer.Argument(
        None, help="Dotted index key, e.g. mro.ctx.edr",
        shell_complete=_shell_complete_index_key,
    ),
    product_ids: list[str] = typer.Argument(
        None,
        help="One or more PIDs to filter to. Optional when --pids-from is given.",
    ),
    pids_from: Path = typer.Option(
        None, "--pids-from",
        help="Read PIDs from PATH. Plain text → one PID per line "
             "(blanks + '#'-comments ignored); .csv → parse and "
             "auto-detect the PID column via the index registry, or "
             "specify --pid-key. Use '-' for stdin (treated as plain "
             "text). Mutually exclusive with positional PIDs.",
    ),
    pid_key: str = typer.Option(
        None, "--pid-key",
        help="When --pids-from is a CSV, name the column to read PIDs "
             "from. Overrides the auto-detection that uses KEY.",
    ),
    pid_suffix: str = typer.Option(
        None, "--pid-suffix",
        help="Append this string to every PID read from --pids-from. "
             "Useful for files that carry observation-level identifiers "
             "when the index actually keys on a more specific product "
             "(e.g. HiRISE obsid + '_RED').",
    ),
    fmt: str = typer.Option(
        "auto", "--format",
        help="Output format: auto (default) | table | csv | jsonl. "
             "auto = transposed Rich table when matched rows < "
             "--max-table-rows, otherwise CSV.",
    ),
    max_table_rows: int = typer.Option(
        None, "--max-table-rows",
        help="Max filtered rows that still get the transposed table; "
             "above this count --format=auto switches to CSV. Defaults "
             "to the `max_table_rows` config key (3 if unset).",
    ),
    report: str = typer.Option(
        "errors-only", "--report",
        help="Missing-PID report mode: errors-only (default summary on "
             "stderr) | full (list every missing PID on stderr).",
    ),
    columns: list[str] = typer.Option(
        None, "--columns", "-c",
        help="Column projection. Repeatable AND comma-separated: "
             "'-c PRODUCT_ID -c IMAGE_TIME' is equivalent to "
             "'--columns PRODUCT_ID,IMAGE_TIME'. Applied to every "
             "output format (table / csv / jsonl).",
    ),
):
    """Filter a registered PDS index to specific PIDs and render the rows.

    Built for the "I have a small list of PIDs, show me those rows" case
    — the natural companion to ``plp fetch ... --pids-from``. Output goes
    to stdout (so it pipes cleanly); the resolution report (prefix
    expansions and missing PIDs) always goes to stderr regardless of
    ``--format``.

    A PID that matches no full PRODUCT_ID exactly but is a leading prefix
    of real ones expands automatically to all matching products — so a
    HiRISE obsid handed to the per-CCD EDR index returns every CCD
    product. An exact match is never expanded.

    Examples:
        plp indexes select mro.ctx.edr P02_001916_2221_XI_42N027W
        plp indexes select mro.ctx.edr P_A P_B P_C
        plp indexes select mro.hirise.edr ESP_075205_0930   # obsid → all CCD products
        plp indexes select mro.ctx.edr --pids-from my_targets.txt
        plp indexes select mro.ctx.edr --pids-from - --format jsonl < pids.txt
    """
    if key is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    from planetarypy.pds import get_index, pid_column, resolve_pids
    _require_index_key(key)

    pids = list(product_ids) if product_ids else []

    if pids_from is not None and pids:
        typer.echo(
            "Error: --pids-from is mutually exclusive with positional PIDs.",
            err=True,
        )
        raise typer.Exit(2)

    if pids_from is not None:
        from planetarypy.pds import read_pids_file
        try:
            pids = read_pids_file(
                pids_from, index_key=key, pid_key=pid_key,
                suffix=pid_suffix,
            )
        except FileNotFoundError as e:
            typer.echo(f"Error: {e}", err=True)
            raise typer.Exit(2)
        except (KeyError, ValueError) as e:
            typer.echo(f"Error: {e}", err=True)
            raise typer.Exit(2)
        if not pids:
            typer.echo(
                f"Error: no PIDs found in {pids_from} (file is empty, "
                "only comments, or the selected column has no values).",
                err=True,
            )
            raise typer.Exit(2)

    if not pids:
        typer.echo(
            "Error: provide at least one PID (positional or --pids-from).",
            err=True,
        )
        raise typer.Exit(2)

    full_df = get_index(key, allow_refresh=False)
    pcol = pid_column(key, full_df)
    # Resolve each requested PID against the index: an exact PRODUCT_ID
    # wins; otherwise a leading-prefix PID (e.g. a HiRISE obsid) expands
    # to every product it prefixes. resolve_pids is the generic mechanism.
    mapping = resolve_pids(key, pids, full_df, prefix=True)
    wanted = {full for ids in mapping.values() for full in ids}
    filtered = full_df[full_df[pcol].astype(str).isin(wanted)]
    expanded = {p: ids for p, ids in mapping.items() if ids and ids != [p]}
    missing = [p for p, ids in mapping.items() if not ids]

    # Column projection: validate against the unprojected `filtered`
    # (which still has every column) and apply to the display copy.
    col_spec = _parse_columns(columns)
    if col_spec is not None:
        bad = [c for c in col_spec if c not in filtered.columns]
        if bad:
            typer.echo(
                f"Error: unknown column(s) {bad!r} in {key!r}. "
                f"Available: {list(filtered.columns)!r}",
                err=True,
            )
            raise typer.Exit(2)
        filtered = filtered[col_spec]

    # Pick effective format.
    if fmt == "auto":
        threshold = _resolved_max_table_rows(max_table_rows)
        effective = "table" if len(filtered) <= threshold else "csv"
    elif fmt in ("table", "csv", "jsonl"):
        effective = fmt
    else:
        typer.echo(
            f"Error: unknown --format: {fmt!r}. "
            "Choose one of: auto, table, csv, jsonl.",
            err=True,
        )
        raise typer.Exit(2)

    # Skip emitting on an empty result: a 0-row transposed table would
    # dump the schema (all field names, no values) and read like a bug.
    # The stderr summary below explains the empty result instead.
    if len(filtered):
        if effective == "table":
            _render_index_rows(
                key, filtered,
                total_rows=len(full_df), total_cols=len(full_df.columns),
                label=f"{len(filtered)} of {len(pids)} requested",
            )
        elif effective == "csv":
            import csv
            import sys
            writer = csv.writer(sys.stdout)
            writer.writerow(list(filtered.columns))
            for _, row in filtered.iterrows():
                writer.writerow([
                    "" if pd_isna(v) else str(v) for v in row.tolist()
                ])
        elif effective == "jsonl":
            import json
            for _, row in filtered.iterrows():
                obj = {
                    col: (None if pd_isna(row[col]) else _jsonable(row[col]))
                    for col in filtered.columns
                }
                typer.echo(json.dumps(obj))

    # Resolution report (always on stderr; format-independent). Prefix
    # expansions are noted first so the user sees a short ID fanned out.
    for p, ids in expanded.items():
        typer.echo(f"  {p!r} → {len(ids)} products by prefix", err=True)

    # Missing-PID report.
    if report == "errors-only":
        if missing:
            typer.echo(
                f"select summary: {len(filtered)} rows / "
                f"{len(pids)} requested, {len(missing)} not found.",
                err=True,
            )
        else:
            typer.echo(
                f"select summary: {len(filtered)} rows / "
                f"{len(pids)} requested, all found.",
                err=True,
            )
    elif report == "full":
        for pid in missing:
            typer.echo(f"MISS {pid}", err=True)
        typer.echo(
            f"select summary: {len(filtered)} rows / "
            f"{len(pids)} requested, {len(missing)} not found.",
            err=True,
        )
    else:
        typer.echo(
            f"Error: unknown --report mode: {report!r}. "
            "Choose one of: errors-only, full.",
            err=True,
        )
        raise typer.Exit(2)

    if missing:
        raise typer.Exit(1)


def _parse_columns(specs) -> list[str] | None:
    """Flatten a ``--columns`` spec into a list of column names.

    Accepts both idioms — and any mix:

    - **Repeated flag** (Typer ``multiple=True``):
      ``-c PRODUCT_ID -c START_TIME`` → ``["PRODUCT_ID", "START_TIME"]``
    - **Comma-separated inside one flag**:
      ``--columns "PRODUCT_ID,START_TIME"`` → ``["PRODUCT_ID", "START_TIME"]``
    - **Mixed**:
      ``-c PRODUCT_ID -c "START,STOP"`` → ``["PRODUCT_ID", "START", "STOP"]``

    Returns ``None`` when no spec was given (so callers default to
    "keep all columns"). Whitespace around each name is stripped, so
    ``-c "PRODUCT_ID , START_TIME"`` works.
    """
    if specs is None:
        return None
    # Coerce a single string to a one-element list for uniform handling
    # (back-compat for callers that still pass a string directly).
    if isinstance(specs, str):
        specs = [specs]
    cols: list[str] = []
    for spec in specs:
        if not spec:
            continue
        for c in spec.split(","):
            c = c.strip()
            if c:
                cols.append(c)
    return cols or None


def _jsonable(value):
    """Best-effort coercion to a JSON-serializable scalar."""
    import datetime as _dt
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if isinstance(value, (_dt.date, _dt.datetime)):
        return value.isoformat()
    return str(value)


def _format_when(d) -> str:
    """Render a datetime with a short relative-time suffix.

    Examples:
        ``2026-05-29 10:16:23  (4d ago)``
        ``(never)``
    """
    if d is None:
        return "(never)"
    import datetime as _dt
    now = _dt.datetime.now()
    # Align tz-awareness if one side has it and the other doesn't.
    if d.tzinfo is not None and now.tzinfo is None:
        now = now.replace(tzinfo=d.tzinfo)
    elif d.tzinfo is None and now.tzinfo is not None:
        d = d.replace(tzinfo=now.tzinfo)
    secs = (now - d).total_seconds()
    if secs < 0:
        rel = "in the future"
    elif secs < 60:
        rel = "just now"
    elif secs < 3600:
        rel = f"{int(secs // 60)}m ago"
    elif secs < 86400:
        rel = f"{int(secs // 3600)}h ago"
    else:
        rel = f"{int(secs // 86400)}d ago"
    return f"{d.strftime('%Y-%m-%d %H:%M:%S')}  ({rel})"


@indexes_app.command("info")
def indexes_info(
    ctx: typer.Context,
    key: str = typer.Argument(None, help="Dotted index key, e.g. cassini.iss.index",
                              shell_complete=_shell_complete_index_key),
):
    """Show config + cache status for a registered PDS index."""
    if key is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    from rich.console import Console
    from rich.table import Table

    from planetarypy.pds import Index
    from planetarypy.pds.utils import (
        _completion_id_col_for,
        _index_config_for,
    )

    _require_index_key(key)

    idx = Index(key)
    cfg = _index_config_for(key)

    table = Table(title=key, title_style="bold", show_header=False, pad_edge=False)
    table.add_column("field", style="cyan", no_wrap=True)
    table.add_column("value", overflow="fold")

    table.add_row("index_key", key)
    # Both URLs come from the access log, which already distinguishes them.
    # `idx.url` is the freshly-resolved *available* URL — reading it here made
    # every `info` call re-scrape a dynamic archive, and labelling it "remote
    # URL" hid which of the two it was.
    log = idx.remote.log
    current_url = log.current_url
    available_url = log.available_url
    if current_url:
        table.add_row("current URL", str(current_url))
    elif idx.local_parq_path.exists():
        # Cached before download() recorded current_url for static indexes.
        # Don't claim provenance we never wrote down.
        table.add_row("current URL", "(not recorded — cached before provenance logging)")
    else:
        table.add_row("current URL", "— (not downloaded)")
    if available_url and str(available_url) != str(current_url):
        table.add_row("available URL", str(available_url))
    table.add_row("remote type", idx.remote_type)

    parq = idx.local_parq_path
    if parq.is_file():
        size_mb = parq.stat().st_size / 1e6
        table.add_row("local cached", f"yes — {parq}  ({size_mb:.1f} MB)")
    else:
        table.add_row("local cached", "no")

    # Freshness state from the access log (when did we last download the
    # parquet, when did we last check upstream, and is a newer one waiting).
    try:
        table.add_row("last updated", _format_when(log.last_update))
        table.add_row("last checked", _format_when(log.last_check))
        try:
            ua = idx.update_available
        except Exception as e:
            ua_text = f"(check failed: {e})"
        else:
            ua_text = "yes — run `plp indexes refresh --cache KEY`" if ua else "no"
        table.add_row("update available?", ua_text)
    except Exception as e:
        table.add_row("last updated/checked", f"(unavailable: {e})")

    table.add_row(
        "completion column", _completion_id_col_for(key)
    )
    if cfg is not None:
        table.add_row("PID column", cfg.product_id_col)
        if cfg.pid_strip_prefix_re:
            table.add_row("pid_strip_prefix_re", cfg.pid_strip_prefix_re)
        if cfg.archive_url:
            table.add_row("archive_url", cfg.archive_url)
        if cfg.seti_volume_group:
            table.add_row("seti_volume_group", cfg.seti_volume_group)

    # Catalog cross-reference
    catalog_keys = []
    from planetarypy.catalog._index_resolver import INDEX_REGISTRY
    for (m, i, p), c in INDEX_REGISTRY.items():
        if c.index_key == key or key in c.extra_index_keys:
            catalog_keys.append(f"{m}.{i}.{p}")
    if catalog_keys:
        table.add_row("catalog entries", "\n".join(sorted(catalog_keys)))

    Console().print(table)


@indexes_app.command("refresh")
def indexes_refresh(
    ctx: typer.Context,
    config: bool = typer.Option(
        False, "--config",
        help="Force-refresh upstream URL config (planetarypy_index_urls.toml).",
    ),
    cache: str = typer.Option(None, "--cache",
                              help="Re-download a specific index's cumulative parquet.",
                              shell_complete=_shell_complete_index_key),
):
    """Refresh upstream index config or re-download a single index."""
    if not config and not cache:
        # No action requested → show help instead of a curt error so the
        # user can read the available switches in place.
        typer.echo(ctx.get_help())
        raise typer.Exit()

    if config:
        from planetarypy.pds.static_index import ConfigHandler
        h = ConfigHandler(force_update=True)
        typer.echo(f"Refreshed upstream config → {h.path}")

    if cache:
        from planetarypy.pds import Index
        _require_index_key(cache)
        idx = Index(cache, force_config_update=False)
        typer.echo(f"Re-downloading {cache} ...", err=True)
        idx.download(force=True)
        typer.echo(f"Cached at: {idx.local_parq_path}")



@indexes_app.command("prune")
def indexes_prune(
    yes: bool = typer.Option(
        False, "--yes", "-y",
        help="Delete the listed files. Without it, prune only reports.",
    ),
):
    """Report (or delete) index caches stranded by an old storage layout.

    A cache is an orphan when its directory is not the one the current layout
    computes for any registered index key -- files left where an earlier
    planetarypy wrote them, or caches whose mission or index key was renamed
    upstream. They are invisible to every other verb and nothing ever reads
    them again.

    Reports only unless --yes is given. With --yes the registered-key list is
    refreshed from upstream first, so a stale local config cannot make a live
    cache look orphaned.

    Examples:
        plp indexes prune             # list what would be deleted
        plp indexes prune --yes       # delete it
    """
    from rich.console import Console
    from rich.table import Table

    from planetarypy.config import config as pconfig
    from planetarypy.pds import find_orphan_index_caches, remove_orphan_index_caches
    from planetarypy.utils import have_internet

    if yes:
        if have_internet():
            from planetarypy.pds.static_index import ConfigHandler
            ConfigHandler(force_update=True)
            typer.echo("Refreshed the index registry from upstream.", err=True)
        else:
            typer.echo(
                "Offline: pruning against the cached index registry.", err=True
            )

    caches = find_orphan_index_caches()
    if not caches:
        typer.echo(f"No orphaned index caches under {pconfig.storage_root}", err=True)
        raise typer.Exit()

    total_files = sum(len(c.files) for c in caches)
    total_bytes = sum(c.n_bytes for c in caches)

    console = Console()
    table = Table(
        title=f"Orphaned index caches under {pconfig.storage_root}",
        title_style="bold",
        header_style="bold magenta",
    )
    table.add_column("size", justify="right", no_wrap=True)
    table.add_column("files", justify="right", no_wrap=True)
    table.add_column("directory", overflow="fold")
    for c in caches:
        table.add_row(
            f"{c.n_bytes / 1e6:.1f} MB", str(len(c.files)), str(c.directory.resolve())
        )
    console.print(table)

    if not yes:
        typer.echo(
            f"\n{total_files} files in {len(caches)} directories, "
            f"{total_bytes / 1e9:.2f} GB. "
            "Nothing deleted -- rerun with --yes to remove them.",
            err=True,
        )
        raise typer.Exit()

    n_files, n_bytes = remove_orphan_index_caches(caches)
    typer.echo(f"\nDeleted {n_files} files, freed {n_bytes / 1e9:.2f} GB.", err=True)



# ── CTX housekeeping ────────────────────────────────────────────────


# ── spicer ───────────────────────────────────────────────────────────


def _spicer_light_time(s, time, observer, observer_code, metakernel):
    """The light-time cell, plus a hint to print below the table (or None).

    Finds mission metakernels for a spacecraft at either end.
    """
    from astropy import constants as const
    from astropy import units as u
    from astropy.time import TimeDelta
    from rich.markup import escape

    from planetarypy.spice import mission_kernels

    try:
        if metakernel is not None:
            mks = [mission_kernels.resolve_metakernel(metakernel)]
        else:
            ends = ((s.body, s.target_id), (observer, observer_code))
            spacecraft = [name for name, code in ends if code < 0]
            mks = list(dict.fromkeys(
                mission_kernels.find_spacecraft_kernel(name, time) for name in spacecraft
            ))
    except (ImportError, LookupError) as e:
        return "[dim](no mission kernels)[/dim]", str(e)
    names = escape(", ".join(mk.name for mk in mks))
    try:
        seconds = s.light_time(time, observer=observer, metakernel=mks)
    except Exception:
        missing = f"{names} doesn't cover this time" if mks else "needs ephemeris kernels"
        return f"[dim]({missing})[/dim]", None
    if seconds < 60:
        # a spacecraft in orbit is milliseconds away; keep those digits
        lt = f"{seconds * u.s:.3f}"
    else:
        # TimeDelta writes "6min 19.2s"; space the units like a Quantity does
        mixed = TimeDelta(round(seconds, 1), format="sec").to_value("quantity_str")
        lt = re.sub(r"(\d)([a-z])", r"\1 \2", mixed)
    distance = (seconds * u.s * const.c).to(u.km)
    if distance < 1e6 * u.km:
        lt += f" (= {distance:,.0f})"
    else:
        lt += f" (= {distance.to_value(u.km) / 1e6:,.3f} million km)"
    return (f"{lt}  [dim]({names})[/dim]" if mks else lt), None


def _spicer_list(Spicer, mission_kernels):
    """Back end of ``plp spicer --list``."""
    from rich.console import Console
    from rich.table import Table

    console = Console()
    bodies = Spicer.supported_bodies()
    table = Table(title=f"Bodies with a shape ({len(bodies)})",
                  title_style="bold", header_style="bold magenta")
    table.add_column("body", style="cyan", no_wrap=True)
    table.add_column("equatorial radius", justify="right")
    for _, name, radius in bodies:
        table.add_row(name.title(), f"{radius:,.1f} km")
    console.print(table)

    try:
        spacecraft = mission_kernels.tracked_spacecraft()
    except ImportError:
        typer.echo("\nSpacecraft: install spice-kernel-db to use mission kernels "
                   "(pip install 'planetarypy[spice]').")
        return
    except LookupError as e:
        typer.echo(f"\nSpacecraft: {e}")
        return
    if not spacecraft:
        typer.echo("\nSpacecraft: spice-kernel-db tracks no mission metakernels yet.")
        return
    table = Table(title="Spacecraft with mission kernels in spice-kernel-db",
                  title_style="bold", header_style="bold magenta")
    table.add_column("mission", style="cyan", no_wrap=True)
    table.add_column("spacecraft")
    for mission, names in spacecraft.items():
        table.add_row(mission, ", ".join(names))
    console.print(table)


@app.command(rich_help_panel=_PANEL_SCIENCE)
def spicer(
    ctx: typer.Context,
    body: str = typer.Argument(
        None, help="NAIF body or spacecraft name or ID, e.g. Mars, Enceladus, MPO"
    ),
    time: str = typer.Option(None, "--time", "-t", help="UTC time (default: now)"),
    lon: float = typer.Option(None, "--lon", help="Longitude [deg] for surface illumination"),
    lat: float = typer.Option(None, "--lat", help="Latitude [deg] for surface illumination"),
    observer: str = typer.Option(
        "EARTH", "--observer",
        help="Body or spacecraft receiving the signal for the light time (name or NAIF ID)",
    ),
    list_bodies: bool = typer.Option(
        False, "--list",
        help="List the bodies with a shape in the loaded kernels, and the spacecraft "
             "spice-kernel-db has mission kernels for",
    ),
    metakernel: str = typer.Option(
        None, "--metakernel",
        help="Mission metakernel or SPK for a spacecraft body or observer (path, or "
             "spice-kernel-db filename); default: one on disk covering --time",
    ),
):
    """Show current SPICE data for a solar system body or spacecraft.

    Without --lon/--lat, shows global properties (L_s, subsolar point,
    solar constant, light time). With coordinates, adds surface illumination.
    A spacecraft (as BODY or --observer) uses kernels already on disk:
    metakernels spice-kernel-db tracks, or trajectories fetched with
    `plp spice spk`. plp spicer itself never downloads.

    Examples:
        plp spicer Mars
        plp spicer Moon --time 2024-06-15T12:00:00
        plp spicer Mars --lon 137.4 --lat -4.6
        plp spicer Mars --observer Jupiter
        plp spicer Mercury --observer MPO --time 2027-06-01
        plp spicer MPO
        plp spicer --list
    """
    if body is None and not list_bodies:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    with _spice_deps():
        from planetarypy.spice import mission_kernels
        from planetarypy.spice._deps import spice
        from planetarypy.spice.spicer import Spicer
    from rich.console import Console
    from rich.table import Table

    if list_bodies:
        _spicer_list(Spicer, mission_kernels)
        return

    def naif_code(name: str, what: str) -> int:
        try:
            return spice.bods2c(name)
        except Exception:
            message = f"Error: {what} {name!r} is not a known NAIF body"
            try:
                spacecraft = mission_kernels.mission_spacecraft(name)
            except (ImportError, LookupError):
                spacecraft = []
            if spacecraft:
                names = ", ".join(repr(sc) for sc in spacecraft)
                message += f"; for the {name.upper()} mission use one of: {names}"
            typer.echo(message, err=True)
            raise typer.Exit(1)

    body_code = naif_code(body, "BODY")
    observer_code = naif_code(observer, "--observer")
    observer_name = spice.bodc2n(observer_code)
    if observer_code > 0:
        observer_name = observer_name.title()

    s = Spicer(body)
    if not s.is_spacecraft and not s.has_shape:
        message = (
            f"Error: SPICE knows {spice.bodc2n(body_code)!r}, but the loaded planetary "
            "constants kernel has no shape for it, so there is nothing to compute. "
            "`plp spicer --list` shows the bodies that work."
        )
        spacecraft = mission_kernels.spacecraft_for_mission(body)
        if spacecraft:
            message += (f" There is also a {body.upper()} mission; SPICE calls its "
                        f"spacecraft {spacecraft!r}: try `plp spicer {spacecraft}`.")
        typer.echo(message, err=True)
        raise typer.Exit(1)
    no_kernels = "[dim](needs ephemeris kernels)[/dim]"
    hints = []

    def attempt(compute, fmt):
        try:
            return fmt(compute())
        except Exception:
            return no_kernels

    if s.is_spacecraft:
        title = f"{spice.bodc2n(body_code)} (spacecraft)"
    else:
        title = s.body
    table = Table(title=title, title_style="bold", header_style="bold magenta")
    table.add_column("quantity", style="cyan", no_wrap=True)
    table.add_column("value", overflow="fold")

    if not s.is_spacecraft:
        r = s.radii
        table.add_row("Radii", f"{r.a:.1f} x {r.b:.1f} x {r.c:.1f} km")
        table.add_row("Reference frame", s.ref_frame)
        table.add_section()
        table.add_row("Solar longitude (L_s)",
                      attempt(lambda: s.solar_longitude(time), lambda ls: f"{ls:.1f}°"))
        table.add_row("Sub-solar point",
                      attempt(lambda: s.subsolar_point(time),
                              lambda p: f"lon={p[0]:.2f}°, lat={p[1]:.2f}°"))
        table.add_row("Solar constant",
                      attempt(lambda: s.solar_constant(time), lambda sc: f"{sc:.0f} W/m²"))

    light_time, hint = _spicer_light_time(s, time, observer, observer_code, metakernel)
    table.add_row(f"Light time from {observer_name}", light_time)
    if hint:
        hints.append(hint)

    if lon is not None and lat is not None:
        table.add_section()
        if s.is_spacecraft:
            table.add_row("Surface illumination", "[dim](a spacecraft has no surface)[/dim]")
        else:
            table.add_row("Surface point", f"lon={lon}°, lat={lat}°")
            try:
                illum = s.illumination(lon=lon, lat=lat, time=time)
                az = s.solar_azimuth_at(lon, lat, time)
                table.add_row("Solar incidence", f"{illum.solar_incidence:.1f}°")
                table.add_row("Solar flux", f"{illum.solar_flux:.0f} W/m²")
                table.add_row("Local solar time", str(illum.local_solar_time))
                table.add_row("Solar azimuth", f"{az:.1f}° (CW from N)")
            except Exception as e:
                table.add_row("Surface illumination", no_kernels)
                hints.append(str(e))

    console = Console()
    console.print(table)
    for hint in hints:
        typer.echo(textwrap.indent(hint, "  "))


# TODO: plp geo sub-app over planetarypy.geo is the next planned CLI
#       surface (Discovery panel). Verbs: crs / bodies / project /
#       unproject / pixel2lonlat / lonlat2pixel. Per the thin-wrapper
#       rule, audit planetarypy.geo for Python-API gaps first — a
#       `bodies()` or `crs_for(body)` lookup likely needs adding.


# ── spice: spice-kernel-db's command tree, plus the NAIF archive verbs ──

try:
    from spice_kernel_db import cli as _skd_cli
except ModuleNotFoundError as _exc:
    if _exc.name != "spice_kernel_db":  # skd is there but one of its imports is broken
        raise
    _skd_cli = None  # the [spice] extra is not installed

_PANEL_NAIF = "naif archives (planetarypy)"


def _spice_group() -> typer.Typer:
    """``plp spice``: planetarypy's own copy of spice-kernel-db's command tree (#51).

    ``mount`` hands out a copy with skd's commands, so the NAIF verbs added
    below stay out of ``skd --help``, and skd's hints name ``plp spice``
    (spice-kernel-db#52). It mounts into a scratch parent here; the copy is
    attached to ``plp`` below like the fallback group.

    Without skd the group carries only planetarypy's NAIF verbs (conda ships
    spiceypy but not skd); bare ``plp spice`` then says how to install it.
    """
    if _skd_cli is not None:
        return _skd_cli.mount(typer.Typer(), "spice")
    from planetarypy._install_hints import SKD_INSTALL_HINT

    group = typer.Typer(
        # the backslashes keep rich markup from eating the brackets
        help="SPICE kernels. The kernel store's verbs (get, ls, check, ...) need "
             "the \\[spice] extra: pip install 'planetarypy\\[spice]'",
        invoke_without_command=True,
    )

    @group.callback()
    def _missing(ctx: typer.Context) -> None:
        if ctx.invoked_subcommand is None:
            typer.echo(SKD_INSTALL_HINT, err=True)
            raise typer.Exit(1)

    return group


def _spice_exit_code(exc: BaseException) -> int | None:
    """skd's exit code for one of its exceptions, or None (the mapping is skd's)."""
    return _skd_cli.exit_code(exc) if _skd_cli is not None else None


spice_app = _spice_group()
app.add_typer(spice_app, name="spice", rich_help_panel=_PANEL_DISCOVERY)


def _naif_verb(name: str):
    """Register a planetarypy verb on the spice group, under the NAIF panel.

    The group is planetarypy's own copy (``mount``), so a reload of this
    module builds a fresh one and nothing is registered twice.
    """
    return spice_app.command(name, rich_help_panel=_PANEL_NAIF)


@contextmanager
def _spice_deps():
    """Report a missing ``[spice]`` extra as one line instead of a traceback.

    ``spice/_deps.py`` raises an ImportError carrying an actionable install
    hint, but it fires several frames deep; unhandled, typer renders it as
    ~70 lines of Rich traceback with the hint buried at the bottom.
    """
    try:
        yield
    except ImportError as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(1)


def _complete_spice_mission(incomplete: str) -> list[str]:
    """Tab completion for the NAIF mission shorthand argument."""
    try:
        from planetarypy.spice.archived_kernels import datasets
    except ImportError:
        return []
    return sorted(m for m in datasets.index
                  if m.lower().startswith(incomplete.lower()))


@_naif_verb("archives")
def spice_archives():
    """List NAIF's archived kernel sets for the subsetter (~39 missions).

    These are the archives `plp spice info` and `plp spice fetch` cut
    kernels from. Which missions have metakernels on the NAIF and ESA
    servers is `plp spice missions` (spice-kernel-db's verb).

    Each row shows the shorthand to use as the mission argument to
    `plp spice info` / `plp spice fetch`, the full mission name, the
    date range covered by the archive, and the cumulative kernel-bundle
    size on the NAIF subsetter.

    \b
    Examples:
        plp spice archives
    """
    from rich.console import Console
    from rich.table import Table

    with _spice_deps():
        from planetarypy.spice.archived_kernels import datasets

    table = Table(
        title=f"NAIF archived kernel sets ({len(datasets)})",
        title_style="bold",
        header_style="bold magenta",
        pad_edge=False,
    )
    table.add_column("shorthand", style="cyan", no_wrap=True)
    table.add_column("mission")
    table.add_column("start", no_wrap=True)
    table.add_column("stop", no_wrap=True)
    table.add_column("size (GB)", justify="right", style="dim")

    for shorthand, row in datasets.iterrows():
        table.add_row(
            shorthand,
            str(row["Mission Name"]),
            str(row["Start Time"]),
            str(row["Stop Time"]),
            f"{row['Data Size (GB)']:g}",
        )
    Console().print(table)


@_naif_verb("info")
def spice_info(
    ctx: typer.Context,
    mission: str = typer.Argument(
        None,
        help="NAIF mission shorthand, e.g. cassini, mro, dawn.",
        autocompletion=_complete_spice_mission,
    ),
):
    """Show date range + archive metadata for one mission.

    Use this before `plp spice fetch` to discover the date window the
    archive covers, the cumulative bundle size, and the upstream
    archive/readme URLs.

    \b
    Examples:
        plp spice info cassini
        plp spice info mro
    """
    if mission is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    with _spice_deps():
        from planetarypy.spice.archived_kernels import datasets

    if mission not in datasets.index:
        _suggest_and_exit(
            mission, sorted(datasets.index), "Unknown mission:",
        )

    row = datasets.loc[mission]

    from rich.console import Console
    from rich.table import Table

    table = Table(
        title=f"{row['Mission Name']} ({mission})",
        title_style="bold",
        header_style="bold magenta",
        show_header=False,
        pad_edge=False,
    )
    table.add_column("field", style="cyan", no_wrap=True)
    table.add_column("value", overflow="fold")
    for label, key in (
        ("date range", None),         # synthesized
        ("data size", "Data Size (GB)"),
        ("PDS version", "PDS3 or PDS4"),
        ("archive readme", "Archive Readme"),
        ("archive link", "Archive Link"),
        ("subsetter URL", "Subset Link"),
    ):
        if key is None:
            value = f"{row['Start Time']}  →  {row['Stop Time']}"
        else:
            value = str(row[key])
            if label == "data size":
                value = f"{row[key]:g} GB"
            elif label == "PDS version":
                value = f"PDS{row[key]}"
        table.add_row(label, value)
    Console().print(table)


@_naif_verb("fetch")
def spice_fetch(
    ctx: typer.Context,
    mission: str = typer.Argument(
        None,
        help="NAIF mission shorthand, e.g. cassini, mro, dawn.",
        autocompletion=_complete_spice_mission,
    ),
    start: str = typer.Option(
        None, "--start", "-s",
        help="UTC start date (inclusive), e.g. 2006-06-01",
    ),
    stop: str = typer.Option(
        None, "--stop", "-e",
        help="UTC stop date (inclusive), e.g. 2006-06-30",
    ),
    save_location: str = typer.Option(
        None, "--save-location", "-d",
        help="Directory for downloaded kernels + metakernel (default: "
             "planetarypy storage_root)",
    ),
):
    """Download a date-scoped subset of a mission's SPICE kernels.

    Thin wrapper around `planetarypy.spice.archived_kernels.
    get_metakernel_and_files()`. Generates a metakernel referencing the
    subsetted kernels; prints the metakernel path to stdout so shell
    composition Just Works:

    \b
        ISIS_PRE='spiceinit from=input.cub mkpre=$(plp spice fetch \\
            cassini --start 2006-06-01 --stop 2006-06-30)'

    \b
    Examples:
        plp spice fetch cassini --start 2006-06-01 --stop 2006-06-30
        plp spice fetch mro -s 2014-01-01 -e 2014-01-31
    """
    if mission is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()
    if start is None or stop is None:
        typer.echo("Error: --start and --stop are both required.", err=True)
        raise typer.Exit(2)

    with _spice_deps():
        from planetarypy.spice.archived_kernels import datasets, get_metakernel_and_files

    if mission not in datasets.index:
        _suggest_and_exit(
            mission, sorted(datasets.index), "Unknown mission:",
        )

    try:
        metakernel = get_metakernel_and_files(
            mission, start, stop, save_location=save_location,
        )
    except Exception as e:
        typer.echo(f"Error: {e}", err=True)
        raise typer.Exit(1)

    # stdout: the metakernel path (pipe-safe for shell composition).
    typer.echo(metakernel)


def _complete_generic_alias(incomplete: str) -> list[str]:
    """Tab completion for the generic-kernel alias argument."""
    try:
        from planetarypy.spice.generic_kernels import GENERIC_KERNEL_ALIASES
    except ImportError:
        return []
    return sorted(a for a in GENERIC_KERNEL_ALIASES
                  if a.startswith(incomplete.lower()))


@_naif_verb("spk")
def spice_spk(
    ctx: typer.Context,
    mission: str = typer.Argument(
        None, help="NAIF mission folder name, e.g. psyche, lucy, mro (case-insensitive)."
    ),
    time: str = typer.Option(None, "--time", "-t", help="UTC time to cover (default: now)"),
    spacecraft: str = typer.Option(
        None, "--spacecraft",
        help="SPICE name or NAIF ID, when it can't be derived from the mission name",
    ),
    max_size: float = typer.Option(
        200, "--max-size", help="Skip SPKs larger than this many MB"
    ),
):
    """Download a mission's current trajectory from NAIF's operational server.

    Most active NASA missions publish no metakernel on
    https://naif.jpl.nasa.gov/pub/naif/, only SPK files, and the PDS archive
    lags months behind. This fetches the newest SPK that covers the spacecraft
    at --time into {storage_root}/spice_kernels/operational/<MISSION>/spk/ and
    prints its path; `plp spicer` then finds it by itself. A covering file
    already on disk is reused without downloading.

    \b
    Examples:
        plp spice spk psyche
        plp spicer PSYC
        plp spice spk lucy --time 2027-04-01
    """
    if mission is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    with _spice_deps():
        from planetarypy.spice.operational_kernels import fetch_spk

    try:
        path = fetch_spk(mission, time, spacecraft=spacecraft, max_size_mb=max_size)
    except (LookupError, ValueError) as e:
        typer.echo(f"Error: {e}", err=True)
        raise typer.Exit(1)
    typer.echo(str(path))


@_naif_verb("generic")
def spice_generic(
    ctx: typer.Context,
    name: str = typer.Argument(
        None,
        help="Short alias (lsk/pck/masses/de432s/de430/mar099s) or a full "
             "path-fragment relative to NAIF's generic_kernels/ URL.",
        autocompletion=_complete_generic_alias,
    ),
    force: bool = typer.Option(
        False, "--force", "-f",
        help="Re-download even if the local cache already has the file.",
    ),
):
    """Fetch one generic SPICE kernel by short alias.

    Generic kernels are the ones needed for *any* SPICE work — leapseconds,
    planetary constants, DE-series planetary ephemerides — and they get
    cached once under ``{storage_root}/spice_kernels/generic/``.

    The aliases the command knows about:

    \b
        lsk      naif0012.tls          (leapseconds)
        pck      pck00010.tpc          (planetary constants)
        masses   de-403-masses.tpc     (DE-403 body masses)
        de432s   de432s.bsp            (JPL DE432s ephemeris, default ~10 MB, 1950-2050)
        de430    de430.bsp             (JPL DE430 ephemeris, full range ~120 MB)
        mar099s  mar099s.bsp           (Mars satellite ephemeris)

    Pass a full path-fragment for unlisted kernels (e.g.
    ``lsk/naif0011.tls`` for an older LSK).

    \b
    Examples:
        plp spice generic lsk
        plp spice generic de430
        plp spice generic lsk/naif0011.tls    # full path for non-default
    """
    if name is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    with _spice_deps():
        from planetarypy.spice.generic_kernels import (
            GENERIC_KERNEL_ALIASES, download_generic_kernel,
        )

    try:
        path = download_generic_kernel(name, overwrite=force)
    except ValueError:
        _suggest_and_exit(
            name, sorted(GENERIC_KERNEL_ALIASES),
            "Unknown generic-kernel alias:",
        )
    except Exception as e:
        typer.echo(f"Error: {e}", err=True)
        raise typer.Exit(1)
    # stdout: the local path (pipe-safe for shell composition).
    typer.echo(path)


# ── example_pid ──────────────────────────────────────────────────────


@app.command("example_pid", rich_help_panel=_PANEL_INSPECT)
def example_pid(
    ctx: typer.Context,
    key: str = typer.Argument(
        None,
        help="Dotted index key, e.g. mro.ctx.edr",
        shell_complete=_shell_complete_index_key,
    ),
):
    """Print an example product ID from a registered PDS index.

    Useful as a seed for `plp fetch`, demo notebooks, and smoke tests.

    Examples:
        plp example_pid mro.ctx.edr
        plp example_pid cassini.iss.index
    """
    if key is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    from planetarypy.pds import get_example_pid

    try:
        pid = get_example_pid(key)
    except ValueError as e:
        typer.echo(f"Error: {e}", err=True)
        raise typer.Exit(1)

    typer.echo(pid)


# ── meta ─────────────────────────────────────────────────────────────


@app.command("meta", rich_help_panel=_PANEL_INSPECT)
def meta(
    ctx: typer.Context,
    key: str = typer.Argument(
        None,
        help="Dotted index key, e.g. mro.ctx.edr",
        shell_complete=_shell_complete_index_key,
    ),
    product_id: str = typer.Argument(
        None,
        help="Product identifier",
        autocompletion=_complete_product_id,
    ),
    long: bool = typer.Option(
        False, "--long", "-l",
        help="Request the long form when the index has a custom display "
             "(no effect on indexes that always return the full row).",
    ),
):
    """Print the metadata row for a product from its PDS cumulative index.

    Thin wrapper around ``planetarypy.pds.get_meta(key, product_id, long=...)``.
    Matches the product ID against the configured (or conventional) PID
    column, tolerant of case and PDS path/extension/version-suffix
    decoration. Indexes may register custom display logic (short summaries,
    multi-row aggregation, …) which the ``--long`` flag toggles into the
    full-row form.

    Examples:
        plp meta mro.ctx.edr P02_001916_2221_XI_42N027W
        plp meta cassini.iss.index 1_N1454725799
    """
    if key is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()
    if product_id is None:
        typer.echo("Error: missing PRODUCT_ID argument.", err=True)
        raise typer.Exit(2)

    from rich.console import Console
    from rich.table import Table

    from planetarypy.pds import get_meta

    try:
        row = get_meta(key, product_id, long=long)
    except ValueError as e:
        typer.echo(f"Error: {e}", err=True)
        raise typer.Exit(1)

    title_pid = (
        row.get("PRODUCT_ID")
        or row.get("OBSERVATION_ID")
        or row.get("FILE_NAME")
        or product_id
    )
    table = Table(
        title=f"{key} — {str(title_pid).strip()}",
        title_style="bold",
        header_style="bold magenta",
        show_lines=False,
        pad_edge=False,
    )
    table.add_column("Field", style="cyan", no_wrap=True)
    table.add_column("Value", overflow="fold")
    for col, val in row.items():
        table.add_row(str(col), "" if val is None else str(val))

    Console().print(table)


# ── constants ────────────────────────────────────────────────────────


def _body_name_set() -> list[str]:
    """All known body names in Title case, sorted. Used for completion
    and for difflib suggestions on misspelt bodies."""
    from planetarypy.constants import bodies
    return sorted({b.name.title() for b in bodies.values()})


def _complete_constants_query(
    ctx: click.Context, args: list[str], incomplete: str
) -> list[str]:
    """Tab completion for the constants subcommand.

    Matches both ``Body`` (return body names) and ``Body.field`` (after a
    dot, return that body's Constant-bearing attributes).
    """
    from planetarypy.constants import bodies

    if "." not in incomplete:
        prefix = incomplete.lower()
        names = ["list"] + _body_name_set()
        return [n for n in names if n.lower().startswith(prefix)]

    body_part, _, field_part = incomplete.partition(".")
    body = bodies.find(body_part)
    if body is None:
        return []
    return sorted(
        f"{body_part}.{name}"
        for name, _ in body.iter_constants()
        if name.startswith(field_part)
    )


def _suggest_and_exit(target: str, choices: list[str], label: str) -> None:
    """Emit ``"<label> 'target'  did you mean: ..."`` on stderr and exit 1.

    Shared between the body-not-found and field-not-found paths of
    `plp constants` so the suggestion UX stays consistent.
    """
    import difflib

    suggestions = difflib.get_close_matches(target, choices, n=3)
    msg = f"{label} {target!r}"
    if suggestions:
        msg += f"  did you mean: {', '.join(suggestions)}?"
    typer.echo(msg, err=True)
    raise typer.Exit(1)


# Category name → discovery helper in planetarypy.constants. Order is the
# display order in the `plp constants list` menu.
_CONSTANTS_CATEGORIES = (
    "planets", "moons", "asteroids", "comets",
    "dwarf_planets", "mission_visited", "sun",
)


def _constants_category_bodies(category: str, parent: str = None) -> list:
    """Bodies for one discovery category, via the constants API helpers.

    ``parent`` only applies to ``moons`` (restricts to that planet's moons).
    """
    from planetarypy import constants as C

    fn = getattr(C, category)
    if category == "moons" and parent is not None:
        return fn(of=parent)
    return fn()


def _complete_constants_category(incomplete: str) -> list[str]:
    return [c for c in _CONSTANTS_CATEGORIES if c.startswith(incomplete.lower())]


def _constants_list(category: str, parent: str) -> None:
    """Back end of ``plp constants list`` — the category menu and drill-down."""
    from rich.console import Console
    from rich.table import Table

    from planetarypy.constants import bodies

    console = Console()

    # ── Bare `list`: the category menu with counts ─────────────────────
    if category is None:
        table = Table(
            title=f"planetarypy.constants — {len(_body_name_set())} bodies",
            title_style="bold",
            header_style="bold magenta",
            caption="Drill in with: plp constants list <category>  "
                    "(categories overlap — e.g. Pluto is planet + dwarf_planet)",
            caption_justify="left",
            pad_edge=False,
        )
        table.add_column("category", style="cyan", no_wrap=True)
        table.add_column("bodies", justify="right")
        for cat in _CONSTANTS_CATEGORIES:
            table.add_row(cat, str(len(_constants_category_bodies(cat))))
        console.print(table)
        return

    # ── `list <category> [parent]`: the bodies in that category ────────
    key = category.lower().replace("-", "_")
    if key not in _CONSTANTS_CATEGORIES:
        _suggest_and_exit(category, list(_CONSTANTS_CATEGORIES),
                          "Unknown category:")

    if parent is not None and key != "moons":
        typer.echo(
            f"Note: parent {parent!r} only applies to 'moons'; ignoring.",
            err=True,
        )
        parent = None

    members = _constants_category_bodies(key, parent)
    if not members:
        where = f" of {parent!r}" if parent else ""
        typer.echo(f"No {key}{where} in the registry.", err=True)
        return

    title = f"{key}"
    if parent:
        title += f" of {parent.title()}"
    title += f" — {len(members)} bodies"
    table = Table(
        title=title,
        title_style="bold",
        header_style="bold magenta",
        pad_edge=False,
    )
    table.add_column("body", style="cyan", no_wrap=True)
    table.add_column("NAIF", justify="right")
    table.add_column("class")
    table.add_column("parent")
    for b in sorted(members, key=lambda b: b.naif_id):
        par = bodies.find(b.parent)
        par_name = par.name.title() if par is not None else ""
        table.add_row(b.name.title(), str(b.naif_id), b.body_class, par_name)
    console.print(table)


@app.command("constants", rich_help_panel=_PANEL_DISCOVERY)
def constants_cmd(
    ctx: typer.Context,
    query: str = typer.Argument(
        None,
        help="Body name (case-insensitive) for the full quantity table, "
             "'Body.field' for one value, or 'list' to browse bodies by "
             "category. Examples: 'Mars', 'mars.GM', 'list', 'list moons'.",
        autocompletion=_complete_constants_query,
    ),
    category: str = typer.Argument(
        None,
        help="With 'list': category to drill into (planets, moons, "
             "asteroids, comets, dwarf_planets, mission_visited, sun).",
        autocompletion=_complete_constants_category,
    ),
    parent: str = typer.Argument(
        None,
        help="With 'list moons': restrict to one planet's moons "
             "(e.g. 'list moons saturn').",
    ),
    at: str = typer.Option(
        None, "--at", "-t",
        help="Time-travel: show the value as of this date (YYYY, YYYY-MM, "
             "or YYYY-MM-DD). Walks PCK editions + NSSDC capture history.",
    ),
):
    """Print per-body planetary constants from PCK + NSSDC sources.

    Three forms:

    \b
        plp constants Mars         # Rich table of every known constant
        plp constants Mars.GM      # Just the value (stdout) + source (stderr)
        plp constants list         # Browse bodies by category

    For the single-field form, the quantity is printed to stdout and the
    source/reference goes to stderr, so output stays pipe-safe::

    \b
        plp constants Mars.GM | awk '{print $1}'

    The ``list`` form is a discovery surface over the registry::

    \b
        plp constants list                 # category menu + counts
        plp constants list moons           # every moon
        plp constants list moons saturn    # moons of Saturn
        plp constants list dwarf_planets

    Body name matching is case-insensitive (``mars`` == ``Mars`` ==
    ``MARS``). Unknown bodies print the closest matches as a suggestion.
    """
    import sys
    from planetarypy.constants import bodies

    # Bare invocation: typer would normally error on the missing
    # positional. Print help instead — friendlier discovery surface.
    if query is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()

    if query.lower() == "list":
        _constants_list(category, parent)
        return

    body_part, dot, field_part = query.partition(".")
    body = bodies.find(body_part)
    if body is None:
        _suggest_and_exit(body_part.title(), _body_name_set(),
                          "Unknown body:")

    if at is not None:
        body = body.at_time(at)

    # ── Field form: stdout=value, stderr=source ────────────────────────
    if dot:
        if not hasattr(body, field_part):
            _suggest_and_exit(
                field_part,
                sorted(n for n, _ in body.iter_constants()),
                f"{body.name.title()} has no field",
            )
        value = getattr(body, field_part)
        if value is None:
            typer.echo(
                f"{body.name.title()}.{field_part} is unset (None)",
                err=True,
            )
            raise typer.Exit(1)
        # stdout: bare value (pipe-safe). stderr: provenance.
        typer.echo(str(value))
        # `source` / `reference` may be empty strings (e.g. on
        # non-Constant fields like Mars.naif_id); only emit when set.
        for label, attr in (("source", "source"), ("reference", "reference")):
            if val := getattr(value, attr, ""):
                print(f"# {label}: {val}", file=sys.stderr)
        return

    # ── Body form: Rich table of every scalar Constant ─────────────────
    from rich.console import Console
    from rich.table import Table

    title = f"{body.name.title()} (NAIF {body.naif_id}, {body.body_class})"
    if at is not None:
        title += f"  — as of {at}"
    table = Table(
        title=title,
        title_style="bold",
        header_style="bold magenta",
        show_lines=False,
        pad_edge=False,
    )
    table.add_column("field", style="cyan", no_wrap=True)
    table.add_column("value", overflow="fold")
    table.add_column("source", overflow="fold", style="dim")

    for field_name, val in body.iter_constants():
        table.add_row(field_name, str(val), val.source)

    Console().print(table)


def _command_name(info) -> str:
    """The name Typer will expose for a registered command.

    ``CommandInfo.name`` is usually ``None`` — Typer derives the verb from the
    callback, turning underscores into dashes — so a manifest that names verbs
    the way users type them has to be compared against the derived form.
    """
    return info.name or info.callback.__name__.replace("_", "-")


def _plugin_manifest(ep):
    """The ``CONTRIBUTES`` manifest for an entry point, or ``None``.

    Looked up first on the module holding ``register`` (the natural place, right
    next to the verbs it describes), then on the distribution's top-level
    package, so a plugin can declare it wherever it reads best.
    """
    import importlib
    import sys

    # `module` is standard on importlib.metadata EntryPoint, but the loader is
    # also driven by test doubles and by anything else that quacks like an entry
    # point, so a missing attribute just means "no manifest" rather than a crash.
    module_path = getattr(ep, "module", None)
    if not module_path:
        return None

    candidates = [module_path, module_path.split(".")[0]]
    for name in candidates:
        module = sys.modules.get(name)
        if module is None:
            try:
                module = importlib.import_module(name)
            except Exception:
                continue
        manifest = getattr(module, "CONTRIBUTES", None)
        if manifest is not None:
            return manifest
    return None


def _verify_contributions(ep, manifest, added_commands: set[str]) -> list[str]:
    """Compare what a plugin promised against what actually landed.

    This is the check that a bare entry-point loader cannot do: a plugin whose
    import silently no-ops still ``register``s without raising, so load success
    says nothing about whether the plugin did its job. The CTX plugin shipped in
    exactly that state — its module resolved to an empty namespace package, so
    ``register_storage_resolver`` never ran and nothing anywhere noticed.

    Returns a list of human-readable complaints; empty means fully satisfied.
    """
    from planetarypy.catalog._resolver import _STORAGE_RESOLVERS
    from planetarypy.pds.meta_display import _META_HANDLERS

    problems = []
    for verb in manifest.get("commands", []):
        if verb not in added_commands:
            problems.append(f"command {verb!r} was declared but never registered")
    for key in manifest.get("storage_resolvers", []):
        if key not in _STORAGE_RESOLVERS:
            problems.append(f"storage resolver {key!r} was declared but never registered")
    for key in manifest.get("meta_handlers", []):
        if key not in _META_HANDLERS:
            problems.append(f"meta handler {key!r} was declared but never registered")
    return problems


def _load_cli_plugins(target: typer.Typer) -> None:
    """Discover and register external CLI plugins under ``plp``.

    Any installed package can extend ``plp`` by declaring an entry point in the
    ``planetarypy.cli_plugins`` group pointing at a ``register(app)`` callable::

        [project.entry-points."planetarypy.cli_plugins"]
        hirise = "planetarypy_hirise.cli:register"

    The callable receives the root Typer app and adds its sub-app or commands
    (e.g. ``app.add_typer(hirise_app, name="hirise")``). A plugin that fails to
    load is skipped with a warning so one broken package can't break ``plp``.

    A plugin may also declare what it intends to contribute::

        CONTRIBUTES = {
            "panel": "HiRISE",
            "commands": ["hibrowse", "hiedr", "himos", "hitif"],
            "storage_resolvers": ["mro.hirise"],
            "meta_handlers": ["mro.hirise"],
        }

    Everything listed is verified after ``register`` returns, and anything
    missing is reported on stderr. The manifest is optional; a plugin without
    one loads exactly as before.

    Commands a plugin adds are also re-panelled into ``"{panel} · {original}"``
    so ``plp --help`` shows the seam between core and each plugin. Prefixing
    rather than replacing keeps whatever grouping the plugin chose for itself.
    """
    from importlib.metadata import entry_points

    try:
        eps = entry_points(group="planetarypy.cli_plugins")
    except TypeError:  # pragma: no cover - importlib.metadata < 3.10 API
        eps = entry_points().get("planetarypy.cli_plugins", [])
    for ep in eps:
        before = {id(info) for info in target.registered_commands}
        try:
            ep.load()(target)
        except Exception as exc:  # never let a plugin break plp
            typer.echo(
                f"Warning: failed to load CLI plugin {ep.name!r}: {exc}", err=True
            )
            continue

        new_infos = [i for i in target.registered_commands if id(i) not in before]
        manifest = _plugin_manifest(ep) or {}
        panel = manifest.get("panel") or ep.name

        for info in new_infos:
            base = info.rich_help_panel
            info.rich_help_panel = f"{panel} · {base}" if base else panel

        problems = _verify_contributions(
            ep, manifest, {_command_name(i) for i in new_infos}
        )
        for problem in problems:
            typer.echo(f"Warning: CLI plugin {ep.name!r}: {problem}", err=True)


def main():
    _load_cli_plugins(app)
    # skd's warnings on stderr for this run, as under `skd` itself (-v turns on INFO)
    logging = _skd_cli.logging_to_stderr() if _skd_cli is not None else nullcontext()
    try:
        with logging:
            app()
    except Exception as exc:
        # spice-kernel-db's own exceptions leave its mounted commands the way
        # they leave `skd`: the message on stderr and skd's exit code (#51).
        code = _spice_exit_code(exc)
        if code is None:
            raise
        typer.echo(str(exc), err=True)
        sys.exit(code)
