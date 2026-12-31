"""Fast unit tests for BNG DuckDB SQL macros and mechanical repository guardrails."""

from __future__ import annotations

import ast
import importlib
import re
import textwrap
import tomllib
import types
from pathlib import Path

import osbng
import pytest
import terrio
import yaml

import build_grids

REPO_ROOT = Path(__file__).resolve().parent.parent
CI_HELPER_MODULES = sorted((REPO_ROOT / "ci_helpers").glob("*.py"))
SHARED_HELPERS = (
    REPO_ROOT / "pipeline_common.py",
    REPO_ROOT / "boundary_snapshots.py",
    REPO_ROOT / "github_adapter.py",
    REPO_ROOT / "geopackage.py",
    *CI_HELPER_MODULES,
)
CLI_SCRIPTS = sorted(p for p in REPO_ROOT.glob("*.py") if p not in SHARED_HELPERS)
AUDITED_TERRIO_VERSION = "0.16.1"


@pytest.fixture(scope="module")
def con():
    conn = build_grids.open_duckdb()
    yield conn
    conn.close()


@pytest.mark.parametrize(
    ("x", "y"),
    [
        (0, 0),
        (530_000, 180_000),
        (534_567, 187_654),
        (325_432, 673_210),
        (400_123, 1_205_678),
        (655_999, 1_220_300),
    ],
)
@pytest.mark.parametrize(
    ("macro", "osbng_res"),
    [
        ("bng_100km", "100km"),
        ("bng_50km", "50km"),
        ("bng_10km", "10km"),
        ("bng_5km", "5km"),
        ("bng_1km", "1km"),
    ],
)
def test_bng_macros_match_osbng_on_arbitrary_coords(
    con, x: int, y: int, macro: str, osbng_res: str
):
    got = con.execute(f"SELECT {macro}(?, ?)", [x, y]).fetchone()[0]
    expected = osbng.xy_to_bng(x, y, osbng_res).bng_ref_compact
    assert got == expected


@pytest.mark.parametrize(
    ("x", "y", "expected"),
    [
        (520_000, 180_000, "TQ28"),
        (530_000, 190_000, "TQ28"),
        (539_999, 199_999, "TQ28"),
        (540_000, 200_000, "TL40"),
        (0, 0, "SV00"),
        (19_999, 19_999, "SV00"),
    ],
)
def test_bng_20km_snaps_arbitrary_coords_to_even_sw_corner(con, x: int, y: int, expected: str):
    got = con.execute("SELECT bng_20km(?, ?)", [x, y]).fetchone()[0]
    assert got == expected


def test_bng_2km_dinty_full_25_cell_layout(con):
    alphabet = "ABCDEFGHIJKLMNPQRSTUVWXYZ"
    assert len(alphabet) == 25
    assert "O" not in alphabet

    for col in range(5):
        for row in range(5):
            # Pick an interior point inside each 2km tetrad of TQ38
            x = 530_000 + col * 2_000 + 750
            y = 180_000 + row * 2_000 + 1_250
            expected = f"TQ38{alphabet[col * 5 + row]}"
            got = con.execute("SELECT bng_2km(?, ?)", [x, y]).fetchone()[0]
            assert got == expected

    # Row 4 (y + 6000m) spells D-I-N-T-Y West to East
    dinty_row = [
        con.execute("SELECT right(bng_2km(?, ?), 1)", [530_000 + c * 2_000, 186_000]).fetchone()[0]
        for c in range(5)
    ]
    assert "".join(dinty_row) == "DINTY"


def test_mechanical_guardrail_terrio_version_reassessed():
    assert terrio.__version__ == AUDITED_TERRIO_VERSION, (
        f"Terrio changed from {AUDITED_TERRIO_VERSION} to {terrio.__version__}. "
        "Run the Terrio upgrade checklist in docs/RUNBOOK.md, then update "
        "AUDITED_TERRIO_VERSION."
    )


def test_mechanical_guardrails_no_gdal_and_required_pragmas():
    assert CLI_SCRIPTS, "Expected standalone CLI scripts at repo root"
    for helper in SHARED_HELPERS:
        assert helper.is_file(), f"Missing shared helper module: {helper.name}"
    for script in (*CLI_SCRIPTS, *SHARED_HELPERS):
        text = script.read_text()
        assert "ST_Read" not in text, f"{script.name}: GDAL ST_Read is banned"
        assert "FORMAT GDAL" not in text, f"{script.name}: GDAL FORMAT GDAL is banned"
        assert "# /// script" not in text, (
            f"{script.name}: do not use PEP 723 '# /// script' blocks; use pyproject.toml + uv.lock"
        )
        if "duckdb.connect(" in text:
            assert "geometry_always_xy = true" in text, (
                f"{script.name}: missing mandatory pragma geometry_always_xy = true"
            )
            assert "geometry_minimum_shredding_size = 0" in text, (
                f"{script.name}: missing mandatory pragma geometry_minimum_shredding_size = 0"
            )
        for lineno, line in enumerate(text.splitlines(), start=1):
            if "# noqa" in line:
                assert "shortcut:" in line, (
                    f"{script.name}:{lineno}: '# noqa' suppression must include a 'shortcut:' explanation"
                )
    for script in CLI_SCRIPTS:
        text = script.read_text()
        assert text.startswith("#!/usr/bin/env -S uv run\n"), (
            f"{script.name}: expected '#!/usr/bin/env -S uv run' shebang"
        )
        assert script.stat().st_mode & 0o111, f"{script.name}: expected executable permission bit"


def _is_subprocess_run(node: ast.Call) -> bool:
    if isinstance(node.func, ast.Attribute):
        if node.func.attr == "runner":
            return True
        return (
            node.func.attr == "run"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "subprocess"
        )
    return False


def _has_auth_header_literal(node: ast.AST) -> bool:
    return any(
        isinstance(child, ast.Constant)
        and isinstance(child.value, str)
        and "authorization:" in child.value.lower()
        for child in ast.walk(node)
    )


def _catches_called_process_error(handler: ast.ExceptHandler) -> bool:
    if handler.type is None:
        return True
    candidates = handler.type.elts if isinstance(handler.type, ast.Tuple) else [handler.type]
    for item in candidates:
        if isinstance(item, ast.Name) and item.id in ("CalledProcessError", "Exception"):
            return True
        if isinstance(item, ast.Attribute) and item.attr == "CalledProcessError":
            return True
    return False


def _unguarded_auth_subprocess_lines(source: str) -> list[int]:
    tree = ast.parse(source)
    unguarded: list[int] = []

    def _visit(node: ast.AST, in_guarded_try: bool) -> None:
        if isinstance(node, ast.Try):
            body_guarded = in_guarded_try or any(
                _catches_called_process_error(h) for h in node.handlers
            )
            for stmt in node.body:
                _visit(stmt, body_guarded)
            for child in (*node.handlers, *node.orelse, *node.finalbody):
                _visit(child, in_guarded_try)
            return
        if (
            isinstance(node, ast.Call)
            and _is_subprocess_run(node)
            and _has_auth_header_literal(node)
        ):
            if not in_guarded_try:
                unguarded.append(node.lineno)
        for child in ast.iter_child_nodes(node):
            _visit(child, in_guarded_try)

    _visit(tree, False)
    return unguarded


def test_mechanical_guardrail_auth_subprocess_calls_catch_called_process_error():
    bad_sample = 'import subprocess\nsubprocess.run(["curl", "-H", f"Authorization: Bearer {t}"], check=True)\n'
    assert _unguarded_auth_subprocess_lines(bad_sample) == [2]
    bad_runner_sample = (
        "class Adapter:\n"
        "    def upload(self):\n"
        '        self.runner(["curl", "-H", f"Authorization: Bearer {t}"], check=True)\n'
    )
    assert _unguarded_auth_subprocess_lines(bad_runner_sample) == [3]

    for script in (*CLI_SCRIPTS, *SHARED_HELPERS):
        unguarded = _unguarded_auth_subprocess_lines(script.read_text())
        assert not unguarded, (
            f"{script.name}:{unguarded}: subprocess.run with Authorization header must catch CalledProcessError to avoid leaking credentials"
        )


BANNED_BRIDGE_INGESTION_SYMBOLS = frozenset(
    {
        "ensure_raw_parquet",
        "build_domain_snapshots",
        "run_ingestion",
        "publish_release_assets",
    }
)


def _banned_bridge_imports(source: str) -> list[str]:
    tree = ast.parse(source)
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "fetch_enrichments":
            for alias in node.names:
                if alias.name in BANNED_BRIDGE_INGESTION_SYMBOLS:
                    found.append(alias.name)
        elif isinstance(node, ast.Attribute) and node.attr in BANNED_BRIDGE_INGESTION_SYMBOLS:
            found.append(node.attr)
    return sorted(set(found))


def test_mechanical_guardrail_build_bridge_stays_offline():
    bad_sample = "from fetch_enrichments import ensure_raw_parquet\n"
    assert _banned_bridge_imports(bad_sample) == ["ensure_raw_parquet"]

    bridge_source = (REPO_ROOT / "build_bridge.py").read_text()
    banned = _banned_bridge_imports(bridge_source)
    assert not banned, (
        f"build_bridge.py must stay offline and never import ingestion symbols: {banned}"
    )


def _top_level_imports(source: str) -> set[str]:
    tree = ast.parse(source)
    modules: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            modules.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module.split(".")[0])
    return modules


def test_mechanical_guardrail_publish_group_imports_stay_lazy():
    assert "huggingface_hub" in _top_level_imports("from huggingface_hub import HfApi\n")
    assert "huggingface_hub" not in _top_level_imports(
        "def sync():\n    from huggingface_hub import HfApi\n"
    )
    for script in (*CLI_SCRIPTS, *SHARED_HELPERS):
        assert "huggingface_hub" not in _top_level_imports(script.read_text()), (
            f"{script.name}: import huggingface_hub lazily inside functions so core `uv sync` jobs stay lean"
        )


def test_mechanical_guardrail_workflows_curl_retries_and_no_process_sub():
    workflows = sorted((REPO_ROOT / ".github" / "workflows").glob("*.yml"))
    assert workflows
    for wf in workflows:
        text = wf.read_text()
        assert "2> >(" not in text, (
            f"{wf.name}: avoid process-substitution stderr redirection `2> >(...)`"
        )
        for lineno, line in enumerate(text.splitlines(), start=1):
            if "curl " in line and "-o " in line:
                assert "--retry" in line, (
                    f"{wf.name}:{lineno}: curl downloads must include `--retry`"
                )


def _workflow_inline_python_blocks(workflow_text: str) -> list[str]:
    blocks: list[str] = []
    lines = workflow_text.splitlines()
    index = 0
    while index < len(lines):
        line = lines[index]
        if "<<'PY'" in line or '<<"PY"' in line:
            body: list[str] = []
            index += 1
            while index < len(lines) and lines[index].strip() != "PY":
                body.append(lines[index])
                index += 1
            blocks.append(textwrap.dedent("\n".join(body)))
        else:
            for match in re.finditer(r"\bpython(?:3)?\s+-c\s+'([^']+)'", line):
                blocks.append(match.group(1))
        index += 1
    return blocks


def _attribute_chain(node: ast.Attribute) -> list[str]:
    parts = [node.attr]
    value = node.value
    while isinstance(value, ast.Attribute):
        parts.append(value.attr)
        value = value.value
    if isinstance(value, ast.Name):
        parts.append(value.id)
        return list(reversed(parts))
    return []


def _shared_helper_roots() -> set[str]:
    return {p.parent.name if p.parent != REPO_ROOT else p.stem for p in SHARED_HELPERS}


def _workflow_inline_python_violations(snippet: str) -> list[str]:
    tree = ast.parse(snippet)
    violations: list[str] = []
    aliases: dict[str, object] = {}
    shared_roots = _shared_helper_roots()

    def _is_shared(mod_name: str) -> bool:
        return mod_name.split(".", 1)[0] in shared_roots

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "ci_sync" or alias.name.startswith("ci_sync."):
                    violations.append(f"imports CLI-only module {alias.name}")
                elif _is_shared(alias.name):
                    module = importlib.import_module(alias.name)
                    root = importlib.import_module(alias.name.split(".", 1)[0])
                    if alias.asname:
                        aliases[alias.asname] = module
                    else:
                        aliases[alias.name.split(".", 1)[0]] = root
        elif isinstance(node, ast.ImportFrom) and node.module:
            if node.module == "ci_sync" or node.module.startswith("ci_sync."):
                violations.append(f"imports CLI-only module {node.module}")
            elif _is_shared(node.module):
                module = importlib.import_module(node.module)
                for alias in node.names:
                    if alias.name == "*":
                        violations.append(f"wildcard import from {node.module}")
                        continue
                    try:
                        value = getattr(module, alias.name)
                    except AttributeError:
                        try:
                            value = importlib.import_module(f"{node.module}.{alias.name}")
                        except ModuleNotFoundError:
                            violations.append(f"missing symbol {node.module}.{alias.name}")
                            continue
                    if isinstance(value, (types.ModuleType, type)):
                        aliases[alias.asname or alias.name] = value

    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            chain = _attribute_chain(node)
            if len(chain) >= 2 and chain[0] in aliases:
                obj: object = aliases[chain[0]]
                for part in chain[1:]:
                    if not hasattr(obj, part):
                        violations.append(f"missing attribute {'.'.join(chain)}")
                        break
                    obj = getattr(obj, part)
            elif (
                isinstance(node.value, ast.Call)
                and isinstance(node.value.func, ast.Name)
                and node.value.func.id in aliases
            ):
                target = aliases[node.value.func.id]
                if not hasattr(target, node.attr):
                    violations.append(f"missing attribute {node.value.func.id}.{node.attr}")
    return sorted(set(violations))


def test_mechanical_guardrail_workflow_inline_python_uses_current_modules():
    assert _workflow_inline_python_violations("import ci_sync\n") == [
        "imports CLI-only module ci_sync"
    ]
    assert _workflow_inline_python_violations(
        "from ci_helpers import ci_reporting\nci_reporting.missing_function()\n"
    ) == ["missing attribute ci_reporting.missing_function"]
    assert (
        _workflow_inline_python_violations(
            "from ci_helpers import ci_reporting\nci_reporting.render_data_diff_markdown()\n"
        )
        == []
    )
    assert _workflow_inline_python_violations(
        "from boundary_snapshots import BoundarySnapshotStore\n"
        "BoundarySnapshotStore().missing_method()\n"
    ) == ["missing attribute BoundarySnapshotStore.missing_method"]
    assert (
        _workflow_inline_python_violations(
            "from boundary_snapshots import BoundarySnapshotStore\n"
            "BoundarySnapshotStore().hydrate_intact_snapshots()\n"
        )
        == []
    )
    assert _workflow_inline_python_blocks(
        "uv run python -c 'from boundary_snapshots import BoundarySnapshotStore' arg\n"
    ) == ["from boundary_snapshots import BoundarySnapshotStore"]

    workflows = sorted((REPO_ROOT / ".github" / "workflows").glob("*.yml"))
    assert workflows
    found_blocks = 0
    for wf in workflows:
        for block in _workflow_inline_python_blocks(wf.read_text()):
            found_blocks += 1
            violations = _workflow_inline_python_violations(block)
            assert not violations, f"{wf.name}: inline Python violations: {violations}"
    assert found_blocks, "Expected inline Python snippets in workflow files"

    from ci_helpers import ci_reporting
    from tests.ci_fixtures import make_manifest, make_snapshots

    pr_body = ci_reporting.render_pr_body(
        make_manifest(), make_manifest(), make_snapshots(), make_snapshots(park_sha="bbbb")
    )
    pr_blocks = _workflow_inline_python_blocks(pr_body)
    assert pr_blocks, "Expected inline Python snippet in render_pr_body() Option 2"
    for block in pr_blocks:
        violations = _workflow_inline_python_violations(block)
        assert not violations, f"render_pr_body(): inline Python violations: {violations}"


def test_mechanical_guardrail_no_hand_rolled_tmp_parquet():
    for script in (*CLI_SCRIPTS, *SHARED_HELPERS):
        if script.name == "pipeline_common.py":
            continue
        assert ".tmp.parquet" not in script.read_text(), (
            f"{script.name}: do not hand-roll '.tmp.parquet' paths; "
            "use pipeline_common.atomic_output_path() or copy_parquet_atomic()"
        )


def test_mechanical_guardrail_commit_msg_hook(tmp_path: Path):
    import subprocess

    hook = REPO_ROOT / ".githooks" / "commit-msg"
    assert hook.is_file(), "Missing .githooks/commit-msg"
    assert hook.stat().st_mode & 0o111, ".githooks/commit-msg must be executable"

    def _run(message: str) -> subprocess.CompletedProcess[str]:
        msg_file = tmp_path / "COMMIT_EDITMSG"
        msg_file.write_text(message)
        return subprocess.run([str(hook), str(msg_file)], capture_output=True, text=True)

    assert _run("fix(verify): check intact snapshots\n\nBody paragraph.\n").returncode == 0
    assert _run("fix(verify): note backticked `\\n` token\n").returncode == 0
    assert _run(f"fix(verify): {'x' * 70}\n").returncode != 0
    assert _run("fix(verify): bad body\n\n- point 1\\n- point 2\n").returncode != 0


def test_mechanical_guardrail_licensing_and_attribution_files_exist():
    licence = (REPO_ROOT / "LICENSE").read_text()
    assert "MIT License" in licence
    assert "Charles Roper" in licence

    expected_licence_headers = {
        "CC-BY-4.0": "Attribution 4.0 International",
        "OGL-UK-3.0": "Open Government Licence v3.0",
        "GPL-3.0-only": "GNU GENERAL PUBLIC LICENSE",
    }
    for spdx_id, header in expected_licence_headers.items():
        text = (REPO_ROOT / "LICENSES" / f"{spdx_id}.txt").read_text()
        assert header in text, f"LICENSES/{spdx_id}.txt is missing its licence text header"

    notice = (REPO_ROOT / "NOTICE").read_text()
    for publisher in (
        "Ordnance Survey",
        "Office for National Statistics",
        "Marine Management Organisation",
        "Welsh National Marine Plan",
        "Marine Scotland",
        "Natural England",
        "Natural Resources Wales",
        "NatureScot",
        "Biological Records Centre",
    ):
        assert publisher in notice
    assert "https://github.com/BiologicalRecordsCentre/vice-counties" in notice


def test_mechanical_guardrail_package_license_and_urls():
    project = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text())["project"]
    assert project["license"] == "MIT"
    assert {"Homepage", "Repository", "Issues"} <= project["urls"].keys()
    assert {"LICENSE", "LICENSES/*", "NOTICE"} <= set(project["license-files"])


def test_mechanical_guardrail_discovery_metadata():
    llms = REPO_ROOT / "llms.txt"
    citation_path = REPO_ROOT / "CITATION.cff"
    assert llms.is_file(), "llms.txt is missing"
    assert citation_path.is_file(), "CITATION.cff is missing"

    citation = yaml.safe_load(citation_path.read_text())
    assert isinstance(citation, dict), "CITATION.cff must parse as a YAML mapping"
    assert citation["cff-version"] == "1.2.0"
    assert any(
        author.get("given-names") == "Charles" and author.get("family-names") == "Roper"
        for author in citation["authors"]
    )


def test_mechanical_guardrail_community_files_and_claude_symlink():
    required = (
        "CONTRIBUTING.md",
        "SECURITY.md",
        ".github/pull_request_template.md",
        ".github/copilot-instructions.md",
        ".github/ISSUE_TEMPLATE/bug_report.yml",
        ".github/ISSUE_TEMPLATE/new_domain.yml",
    )
    for relative in required:
        assert (REPO_ROOT / relative).is_file(), f"{relative} is missing"

    claude = REPO_ROOT / "CLAUDE.md"
    assert claude.is_symlink(), "CLAUDE.md must be a symlink"
    assert claude.readlink() == Path("AGENTS.md")
    assert "AGENTS.md" in (REPO_ROOT / ".github" / "copilot-instructions.md").read_text()


def test_mechanical_guardrail_issue_templates_parse():
    template_dir = REPO_ROOT / ".github" / "ISSUE_TEMPLATE"
    templates = sorted(template_dir.glob("*.yml"))
    assert templates, "Expected YAML issue templates"
    for template in templates:
        data = yaml.safe_load(template.read_text())
        assert isinstance(data, dict), f"{template.name}: must parse as a YAML mapping"
        for key in ("name", "description", "body"):
            assert key in data, f"{template.name}: missing {key}"
        assert isinstance(data["body"], list) and data["body"], (
            f"{template.name}: body must be a non-empty list"
        )
        for item in data["body"]:
            assert isinstance(item, dict), f"{template.name}: body entries must be mappings"
            assert "type" in item and "attributes" in item, (
                f"{template.name}: body entries need type and attributes"
            )


def _private_cross_script_imports(source: str, cli_modules: set[str]) -> list[str]:
    tree = ast.parse(source)
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            leaf = node.module.rsplit(".", 1)[-1]
            if leaf in cli_modules:
                for alias in node.names:
                    if alias.name.startswith("_"):
                        found.append(f"{node.module}.{alias.name}")
    return sorted(set(found))


def test_mechanical_guardrail_no_private_cross_script_imports():
    known_modules = {p.stem for p in (*CLI_SCRIPTS, *SHARED_HELPERS)} | {
        p.parent.name for p in SHARED_HELPERS if p.parent != REPO_ROOT
    }
    assert _private_cross_script_imports("from ci_sync import _fmt_int\n", known_modules) == [
        "ci_sync._fmt_int"
    ]
    assert _private_cross_script_imports("from ci_helpers import _secret\n", known_modules) == [
        "ci_helpers._secret"
    ]
    assert (
        _private_cross_script_imports("from pipeline_common import fmt_int\n", known_modules) == []
    )

    for script in (*CLI_SCRIPTS, *SHARED_HELPERS):
        bad = _private_cross_script_imports(script.read_text(), known_modules - {script.stem})
        assert not bad, (
            f"{script.name}: do not import private helpers from sibling scripts ({bad}); "
            "move shared helpers to pipeline_common.py"
        )


def _ci_helper_sibling_imports(source: str) -> set[str]:
    tree = ast.parse(source)
    siblings: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module:
            if node.level == 1:
                siblings.add(node.module.split(".", 1)[0])
            elif node.module == "ci_helpers":
                siblings.update(alias.name for alias in node.names)
            elif node.module.startswith("ci_helpers."):
                siblings.add(node.module.removeprefix("ci_helpers.").split(".", 1)[0])
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("ci_helpers."):
                    siblings.add(alias.name.removeprefix("ci_helpers.").split(".", 1)[0])
    return siblings


def test_mechanical_guardrail_ci_helpers_router_and_dependencies():
    package_dir = REPO_ROOT / "ci_helpers"
    assert package_dir.is_dir(), "Expected ci_helpers package directory"
    expected_modules = {"__init__.py", "ci_reporting.py", "hf_mirror.py", "release_packaging.py"}
    assert {p.name for p in CI_HELPER_MODULES} == expected_modules

    router_tree = ast.parse((REPO_ROOT / "ci_sync.py").read_text())
    router_defs = {
        node.name
        for node in router_tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    assert router_defs == {"main"}, (
        "ci_sync.py must stay a thin CLI router and define only main(); "
        f"found {sorted(router_defs)}"
    )

    allowed_siblings = {
        "ci_reporting.py": set(),
        "hf_mirror.py": set(),
        "release_packaging.py": {"ci_reporting"},
    }
    for filename, allowed in allowed_siblings.items():
        siblings = _ci_helper_sibling_imports((package_dir / filename).read_text())
        assert siblings <= allowed, (
            f"ci_helpers/{filename}: disallowed sibling imports {sorted(siblings - allowed)}"
        )


def test_mechanical_guardrail_agents_md_lists_all_runnable_scripts():
    agents_text = (REPO_ROOT / "AGENTS.md").read_text()
    section = agents_text.split("## Runnable Scripts\n", 1)[1].split("\n## ", 1)[0]
    missing = [script.name for script in CLI_SCRIPTS if f"`{script.name}`" not in section]
    assert not missing, f"AGENTS.md ## Runnable Scripts is missing: {missing}"


def test_release_catalogue_invariants():
    import pipeline_common as pc

    assert len(pc.RELEASE_ASSETS) == 14
    keys = [a.key for a in pc.RELEASE_ASSETS]
    names = [a.filename for a in pc.RELEASE_ASSETS]
    assert len(keys) == len(set(keys))
    assert len(names) == len(set(names))
    assert "datapackage.json" not in names
    assert "SHA256SUMS" not in names

    assert [r.label for r in pc.GRID_RESOLUTIONS] == [
        "100km",
        "50km",
        "20km",
        "10km",
        "5km",
        "2km",
        "1km",
    ]
    assert pc.GRID_LAYER_ORDER == tuple(r.layer_name for r in pc.GRID_RESOLUTIONS)
    assert all(r.area_m2 == float(r.size_m * r.size_m) for r in pc.GRID_RESOLUTIONS)

    permissive_hf = pc.hf_mirror_parquets("permissive")
    assert permissive_hf[0] == "bng_admin_bridge.parquet"
    assert set(permissive_hf) == {
        *(f"{layer}.parquet" for layer in pc.GRID_LAYER_ORDER),
        "bng_admin_bridge.parquet",
        "bng_entities.parquet",
    }
    assert "bng_admin_bridge_vice_county.parquet" not in permissive_hf
    assert pc.hf_mirror_parquets("vice_county") == ("bng_admin_bridge_vice_county.parquet",)
    assert pc.hf_mirror_licences("permissive") == ("CC-BY-4.0.txt", "OGL-UK-3.0.txt")
    assert pc.hf_mirror_licences("vice_county") == ("GPL-3.0-only.txt",)

    assert pc.RELEASE_ASSETS_BY_NAME["osgb_grids.gpkg"].mirror_target == "github_only"
    assert pc.RELEASE_ASSETS_BY_NAME["osgb_vice_counties.gpkg"].mirror_target == "github_only"
    assert [a.filename for a in pc.RELEASE_ASSETS if a.site_summary is not None] == [
        "bng_admin_bridge.parquet",
        "bng_admin_bridge_vice_county.parquet",
        "bng_entities.parquet",
        "osgb_grids.gpkg",
        "osgb_vice_counties.gpkg",
    ]

    assert pc.asset_licence_label("bng_admin_bridge.parquet") == "CC-BY-4.0 + OGL-UK-3.0"
    assert pc.asset_licence_label("bng_admin_bridge_vice_county.parquet") == "GPL-3.0-only"
    assert pc.asset_licence_label("osgb_vice_counties.gpkg") == "GPL-3.0-only"
    assert pc.asset_licence_label("bng_entities.parquet") == "CC-BY-4.0"
    assert pc.asset_licence_label("datapackage.json") == "CC-BY-4.0"
    assert pc.asset_licence_label("SHA256SUMS") == "CC-BY-4.0"
    with pytest.raises(KeyError):
        pc.asset_licence_label("does_not_exist.parquet")

    assert pc.schema_field_names(pc.GRID_SCHEMA) == [
        "bng_ref",
        "tile_100km",
        "tile_10km",
        "england",
        "wales",
        "scotland",
        "geometry",
    ]
    assert pc.schema_field_names(pc.BRIDGE_SCHEMA) == [
        "bng_ref",
        "resolution",
        "domain",
        "entity_code",
        "entity_name",
        "intersection_area_m2",
        "coverage_pct",
    ]
    assert pc.schema_field_names(pc.ENTITIES_SCHEMA) == [
        "domain",
        "entity_code",
        "entity_name",
        "licence",
        "target_bridge_file",
    ]
    assert pc.BRIDGE_INDEX_COLUMNS == ("domain", "resolution", "bng_ref", "entity_code")
    assert pc.VICE_COUNTY_BRIDGE_INDEX_COLUMNS == ("bng_ref", "resolution", "entity_code")


def _string_constants_for_catalogue_scan(
    tree: ast.AST, *, skip_module_level: bool
) -> list[ast.Constant]:
    docstring_ids = {
        id(body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
        and (body := node.body)
        and isinstance(body[0], ast.Expr)
        and isinstance(body[0].value, ast.Constant)
        and isinstance(body[0].value.value, str)
    }
    if not skip_module_level:
        return sorted(
            (
                node
                for node in ast.walk(tree)
                if isinstance(node, ast.Constant)
                and isinstance(node.value, str)
                and id(node) not in docstring_ids
            ),
            key=lambda node: (node.lineno, node.col_offset),
        )
    found: dict[int, ast.Constant] = {}

    def _collect(node: ast.AST) -> None:
        for child in ast.iter_child_nodes(node):
            if (
                isinstance(child, ast.Constant)
                and isinstance(child.value, str)
                and id(child) not in docstring_ids
            ):
                found[id(child)] = child
            _collect(child)

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            _collect(node)
    return sorted(found.values(), key=lambda node: (node.lineno, node.col_offset))


def test_mechanical_guardrail_single_release_catalogue():
    import pipeline_common as pc

    retired_symbols = {
        "HF_PERMISSIVE_PARQUETS",
        "HF_VICE_COUNTY_PARQUETS",
        "HF_PERMISSIVE_LICENCES",
        "HF_VICE_COUNTY_LICENCES",
        "GRID_SCHEMA_FIELDS",
        "BRIDGE_SCHEMA_FIELDS",
        "ENTITIES_SCHEMA_FIELDS",
        "GRID_LAYER_META",
        "SUPPORTING_ASSETS",
        "_asset_licence_label",
        "_domain_bridge_path",
        "publish_release_assets",
        "ensure_release_exists",
        "list_release_tags",
        "promote_staging_assets",
        "upsert_pipeline_alert",
    }
    asset_filenames = {a.filename for a in pc.RELEASE_ASSETS}
    resolution_labels = {spec.label for spec in pc.GRID_RESOLUTIONS}
    catalogue_consumers = (
        "benchmark_subdivide.py",
        "build_grids.py",
        "build_bridge.py",
        "verify_pipeline.py",
        "ci_sync.py",
        "build_site.py",
        "ci_helpers/ci_reporting.py",
        "ci_helpers/release_packaging.py",
    )

    for script in (*CLI_SCRIPTS, *CI_HELPER_MODULES):
        tree = ast.parse(script.read_text(), filename=str(script))
        defined = (
            {
                target.id
                for node in tree.body
                if isinstance(node, ast.Assign)
                for target in node.targets
                if isinstance(target, ast.Name)
            }
            | {
                node.target.id
                for node in tree.body
                if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
            }
            | {
                node.name
                for node in tree.body
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            }
        )
        redefined = sorted(defined & retired_symbols)
        assert not redefined, (
            f"{script.name}: do not re-define retired catalogue symbol(s) {redefined}; "
            "read from pipeline_common.py"
        )

        for node in ast.walk(tree):
            if isinstance(node, (ast.List, ast.Tuple, ast.Set)):
                str_elts = {
                    elt.value
                    for elt in node.elts
                    if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
                }
                asset_hits = str_elts & asset_filenames
                assert len(asset_hits) < 3, (
                    f"{script.name}:{getattr(node, 'lineno', '?')}: hardcoded multi-asset "
                    f"literal {sorted(asset_hits)}; derive from pipeline_common.RELEASE_ASSETS"
                )
                res_hits = str_elts & resolution_labels
                assert len(res_hits) < 3, (
                    f"{script.name}:{getattr(node, 'lineno', '?')}: hardcoded multi-resolution "
                    f"literal {sorted(res_hits)}; derive from pipeline_common.GRID_RESOLUTIONS"
                )
            elif isinstance(node, ast.Dict):
                res_key_hits = {
                    key.value
                    for key in node.keys
                    if isinstance(key, ast.Constant)
                    and isinstance(key.value, str)
                    and key.value in resolution_labels
                }
                assert len(res_key_hits) < 3, (
                    f"{script.name}:{getattr(node, 'lineno', '?')}: hardcoded multi-resolution "
                    f"dict {sorted(res_key_hits)}; derive from pipeline_common.GRID_RESOLUTIONS"
                )

    catalogue_literals = {
        **{asset.filename: "Release Asset filename" for asset in pc.RELEASE_ASSETS},
        **{asset.key: "Release Asset key" for asset in pc.RELEASE_ASSETS},
        **{licence: "SPDX licence identifier" for licence in pc.LICENCE_DEFS},
        **{spec.label: "Grid Tile resolution label" for spec in pc.GRID_RESOLUTIONS},
    }
    token_patterns = {
        value: (kind, re.compile(rf"(?<![A-Za-z0-9_]){re.escape(value)}(?![A-Za-z0-9_])"))
        for value, kind in catalogue_literals.items()
    }
    sample_tree = ast.parse("def f():\n    '''manifest'''\n    return 'osgb_grids.gpkg'\n")
    sample_constants = _string_constants_for_catalogue_scan(sample_tree, skip_module_level=True)
    assert [node.value for node in sample_constants] == ["osgb_grids.gpkg"]

    for script in SHARED_HELPERS:
        tree = ast.parse(script.read_text(), filename=str(script))
        for node in _string_constants_for_catalogue_scan(
            tree, skip_module_level=script.name == "pipeline_common.py"
        ):
            if not isinstance(node.value, str):
                continue
            # release_asset_path compares AssetLocation literals; "manifest" collides with an asset key.
            if script.name == "pipeline_common.py" and node.value == "manifest":
                continue
            hits = [
                f"{kind} {value!r}"
                for value, (kind, pattern) in token_patterns.items()
                if pattern.search(node.value)
            ]
            assert not hits, (
                f"{script.name}:{node.lineno}: hardcoded catalogue literal(s) "
                f"{', '.join(hits)}; derive from pipeline_common.py"
            )

    for name in catalogue_consumers:
        tree = ast.parse((REPO_ROOT / name).read_text(), filename=name)
        imports_common = any(
            isinstance(node, ast.ImportFrom) and node.module == "pipeline_common"
            for node in ast.walk(tree)
        )
        assert imports_common, f"{name}: must import Release Asset catalogue from pipeline_common"


def test_mechanical_guardrail_gpkg_metadata_catalogue_helpers():
    import pipeline_common as pc

    gpkg_layer_keys = (*pc.GRID_LAYER_ORDER, "bng_admin_bridge")
    for key in gpkg_layer_keys:
        asset = pc.RELEASE_ASSETS_BY_KEY[key]
        assert asset.gpkg_layer_identifier, (
            f"{asset.filename}: missing gpkg_layer_identifier in RELEASE_ASSETS"
        )
        assert "{crs}" in asset.gpkg_layer_identifier, (
            f"{asset.filename}: gpkg_layer_identifier must use the {{crs}} placeholder"
        )

    legacy_attribution_constants = {"ENTITIES_ATTRIBUTION"}
    publishers = tuple(pc.UPSTREAM_PUBLISHERS.values())
    for script in (*CLI_SCRIPTS, *SHARED_HELPERS):
        tree = ast.parse(script.read_text(), filename=str(script))
        for node in tree.body:
            if isinstance(node, ast.Assign):
                names = [t.id for t in node.targets if isinstance(t, ast.Name)]
                value = node.value
            elif (
                isinstance(node, ast.AnnAssign)
                and isinstance(node.target, ast.Name)
                and node.value is not None
            ):
                names = [node.target.id]
                value = node.value
            else:
                continue
            for name in names:
                if not name.endswith("_ATTRIBUTION") or name in legacy_attribution_constants:
                    continue
                if (
                    isinstance(value, ast.Call)
                    and isinstance(value.func, ast.Name)
                    and value.func.id == "upstream_attribution"
                ):
                    continue
                literals = [
                    child.value
                    for child in ast.walk(value)
                    if isinstance(child, ast.Constant) and isinstance(child.value, str)
                ]
                if any(
                    publisher in literal or pc.OGL_UK_LICENCE in literal
                    for literal in literals
                    for publisher in publishers
                ):
                    raise AssertionError(
                        f"{script.name}:{node.lineno}: {name} hardcodes upstream attribution; "
                        "use pipeline_common.upstream_attribution()"
                    )


def test_mechanical_guardrail_svgo_version_pinned():
    import build_cartography

    assert re.fullmatch(r"svgo@\d+\.\d+\.\d+", build_cartography.SVGO_PACKAGE), (
        f"build_cartography.SVGO_PACKAGE must pin an exact version, got "
        f"{build_cartography.SVGO_PACKAGE!r}"
    )

    floating_pattern = re.compile(r"""npx\s+(?:--yes\s+|-y\s+)?svgo(?!@\d+\.\d+\.\d+)""")
    for path in (
        *CLI_SCRIPTS,
        *SHARED_HELPERS,
        *sorted((REPO_ROOT / ".github" / "workflows").glob("*.yml")),
    ):
        text = path.read_text()
        assert not floating_pattern.search(text), (
            f"{path.name}: unpinned 'npx svgo' found; pin an exact svgo@x.y.z version"
        )
        if path.suffix == ".py":
            tree = ast.parse(text, filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, (ast.List, ast.Tuple)):
                    strs = [
                        elt.value
                        for elt in node.elts
                        if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
                    ]
                    assert not (({"--yes", "-y", "npx"} & set(strs)) and "svgo" in strs), (
                        f"{path.name}:{getattr(node, 'lineno', '?')}: unpinned 'svgo' in npx args"
                    )


def test_upstream_attribution_derives_year_from_build_timestamp():
    from datetime import datetime, timezone

    import pipeline_common as pc

    assert (
        pc.upstream_attribution(("Ordnance Survey",), built_at="2027-01-15T00:00:00Z")
        == f"{pc.ATTRIBUTION_PREFIX} Contains Ordnance Survey data "
        f"© Crown copyright and database right 2027, licensed under {pc.OGL_UK_LICENCE}."
    )
    # Offset crossing into 2027 UTC must derive 2027 from the UTC instant.
    assert "2027" in pc.upstream_attribution(
        ("Ordnance Survey", "Marine Scotland"),
        built_at="2026-12-31T23:30:00-02:00",
    )
    current_year = datetime.now(timezone.utc).year
    default_attr = pc.upstream_attribution(("Ordnance Survey",))
    assert f"© Crown copyright and database right {current_year}," in default_attr


def test_mechanical_guardrail_no_hardcoded_2026_attribution():
    pattern = re.compile(r"Crown copyright[^\n]*2026")
    for script in (*CLI_SCRIPTS, *SHARED_HELPERS):
        matches = pattern.findall(script.read_text())
        assert not matches, (
            f"{script.name}: hardcoded 2026 copyright attribution found ({matches}); "
            "derive the year from the build timestamp"
        )


_FIELD_NOTES_SECTION_PATTERNS = (
    re.compile(r"^### 1\. (?:The )?Engineering Problem(?: & Why It Matters)?$"),
    re.compile(r"^### 2\. Concept Primer$"),
    re.compile(r"^### 3\. Implementation & Tradeoffs$"),
    re.compile(r"^### 4\. Empirical Telemetry$"),
    re.compile(r"^### 5\. Gotchas & Edge Cases(?: Encountered)?$"),
)


def _field_notes_heading_violations(text: str) -> list[str]:
    entries = re.split(r"(?m)^(?=## )", text)
    violations: list[str] = []
    for entry in entries[1:]:
        title = entry.splitlines()[0]
        headings = re.findall(r"(?m)^### [1-5]\..+$", entry)
        if len(headings) != len(_FIELD_NOTES_SECTION_PATTERNS) or any(
            not pat.match(h) for pat, h in zip(_FIELD_NOTES_SECTION_PATTERNS, headings, strict=True)
        ):
            violations.append(f"{title}: got {headings}")
    return violations


def test_mechanical_guardrail_field_notes_headings():
    bad_sample = (
        "## Issue #99 — Example\n"
        "### 1. Engineering problem\n"
        "### 2. Concept Primer\n"
        "### 3. Implementation and tradeoffs\n"
        "### 4. Empirical Telemetry\n"
        "### 5. Gotchas & Edge Cases\n"
    )
    assert _field_notes_heading_violations(bad_sample), "Expected lowercase headings to fail"

    violations = _field_notes_heading_violations(
        (REPO_ROOT / "docs" / "FIELD_NOTES.md").read_text()
    )
    assert not violations, (
        f"docs/FIELD_NOTES.md entries must use the 5 Title Case '&' headings: {violations}"
    )
