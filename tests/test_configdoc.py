import json
import re

import yaml
from pydantic import BaseModel, Field, SecretStr

from sf2loki import configdoc


def test_example_yaml_parses_and_covers_top_sections():
    text = configdoc.example_yaml()
    doc = yaml.safe_load(text)
    assert set(doc) >= {"salesforce", "sources", "sink", "state", "service"}


def test_example_yaml_masks_secrets_and_uses_duration_shorthand():
    text = configdoc.example_yaml()
    assert "BEGIN PRIVATE KEY" not in text and "-----" not in text
    # duration fields render as go-style shorthand, not timedelta repr
    assert "0:05:00" not in text and "PT" not in text
    assert "5m" in text  # e.g. limits.poll_interval / eventlog poll_interval


def test_example_yaml_marks_required_fields():
    text = configdoc.example_yaml()
    # client_id and loki.url are required leaves
    assert "client_id" in text and "url" in text


def test_example_yaml_renders_list_of_models_as_empty_list_with_commented_item():
    # list[Model] fields (e.g. EventLogObjectConfig, EventLogFileTypeConfig) render
    # as their valid empty default, with the example item as a YAML list of
    # mappings in comments: an active placeholder item does not validate.
    text = configdoc.example_yaml()
    doc = yaml.safe_load(text)
    assert doc["sources"]["eventlog_objects"]["objects"] == []
    assert doc["sources"]["eventlogfile"]["event_types"] == []
    assert "# Example item (uncomment and adapt):" in text
    uncommented = [
        line.replace("# ", "", 1) if line.lstrip().startswith("# ") else line
        for line in text.splitlines()
    ]
    assert any(line.lstrip().startswith("- name:") for line in uncommented)


def test_example_yaml_renders_wildcard_list_as_literal_list():
    # Regression: a ["*"] default must round-trip as the literal list ["*"],
    # not as an unquoted "*" which YAML would parse as an alias reference.
    doc = yaml.safe_load(configdoc.example_yaml())
    assert doc["sources"]["pubsub"]["include"] == ["*"]


def test_example_yaml_never_leaks_pydantic_undefined_sentinel():
    # Regression: a required leaf with no example/default must fall back to a
    # type-appropriate stub, never leak the PydanticUndefined sentinel.
    text = configdoc.example_yaml()
    assert "PydanticUndefined" not in text


def test_secret_leaf_marks_required_when_no_default():
    # Finding 2: the secret-field render branch must append the same
    # required_tag the generic leaf branch appends. No required SecretStr
    # field exists in the real Config model (all have Optional[..] = None
    # with a *_file fallback), so exercise the private render helper directly
    # against a minimal local model with a required secret leaf.
    class _RequiredSecretModel(BaseModel):
        api_token: SecretStr = Field(description="A required secret token.")

    lines: list[str] = []
    field = _RequiredSecretModel.model_fields["api_token"]
    configdoc._render_field("api_token", field, "", lines)

    assert len(lines) == 1
    assert "(required)" in lines[0]


def test_example_yaml_comments_out_inline_secrets_but_keeps_file_fields_active():
    # Finding: inline SecretStr fields (private_key, client_secret, ...) take
    # precedence over their sibling *_file field at load time, so an active
    # placeholder line here would silently shadow a real mounted secret file.
    # The example must comment out the inline secret key while keeping the
    # *_file field active, and keep the inline option discoverable as a
    # commented hint.
    text = configdoc.example_yaml()
    doc = yaml.safe_load(text)

    salesforce = doc["salesforce"]
    assert "private_key" not in salesforce
    assert "client_secret" not in salesforce
    assert "private_key_file" in salesforce
    assert "client_secret_file" in salesforce

    assert "# private_key:" in text
    assert "# client_secret:" in text


def test_reference_markdown_has_a_section_per_model_and_lists_limits():
    md = configdoc.reference_markdown()
    assert md.startswith("---\nkind: reference\nreader: operator\n---\n\n# ")
    assert "salesforce" in md and "limits" in md and "telemetry" in md
    assert "| Field |" in md  # a table header


def test_reference_markdown_masks_secrets():
    # Regression (deferred from Task 3): reference_markdown() must never leak
    # real secret material or private-key-shaped text — every secret field
    # (SecretStr leaves and *_file secret paths alike) renders the masked
    # placeholder in its Default column instead.
    md = configdoc.reference_markdown()
    assert "private_key" in md
    assert "-----" not in md
    assert "BEGIN PRIVATE KEY" not in md
    for line in md.splitlines():
        if line.startswith(("| `private_key`", "| `client_secret`")):
            assert "*(secret)*" in line


def test_render_narrative_comment_wraps_docstring_body_above_model_field():
    # The generator recovers a nested model's class-docstring *body* (the
    # paragraphs after the one-line summary) as a wrapped "#"-comment block
    # rendered immediately above that model's key — this is how the rich
    # pedagogical narrative Task 1 moved into class docstrings (e.g.
    # SourcesConfig's either/or-per-category essay) survives into the
    # generated example.yaml instead of only living in --help/source.
    class _Inner(BaseModel):
        """One-line summary.

        This is the narrative body that should appear as a wrapped comment
        block above the field, not just the one-line summary.
        """

        x: int = Field(default=1, description="An int.")

    class _Outer(BaseModel):
        inner: _Inner = Field(default_factory=_Inner, description="desc")

    lines: list[str] = []
    configdoc._render_field("inner", _Outer.model_fields["inner"], "", lines)

    comment_lines = [line for line in lines if line.startswith("#")]
    assert comment_lines, "expected at least one narrative comment line"
    joined = " ".join(line.lstrip("# ") for line in comment_lines)
    assert "narrative body" in joined
    # The one-line summary itself must not be duplicated into the body block.
    assert "One-line summary" not in joined
    # The narrative comment must precede the field's own "inner:" line.
    inner_index = next(i for i, line in enumerate(lines) if line.startswith("inner:"))
    assert lines.index(comment_lines[0]) < inner_index


def test_json_schema_is_valid_json_for_config():
    obj = json.loads(configdoc.json_schema())
    assert obj["title"] == "Config"
    assert "properties" in obj


def test_reference_markdown_uses_real_defaults_and_unwraps_annotated():
    md = configdoc.reference_markdown()
    assert "FieldInfo(" not in md
    assert "typing.Annotated" not in md

    rows = {}
    current_section = ""
    for line in md.splitlines():
        if line.startswith("## "):
            current_section = line.removeprefix("## ").strip()
        elif line.startswith("| `"):
            parts = [cell.strip() for cell in line.strip("|").split("|")]
            if len(parts) >= 4:
                rows[(current_section, parts[0].strip("`"))] = parts[1:4]

    assert rows[("PubSubConfig", "topics")][1] == "[]"
    assert rows[("PubSubConfig", "expired_replay_fallback")] == [
        "`dict[str, Literal['EARLIEST', 'LATEST']]`",
        "{}",
        "no",
    ]
    assert rows[("PubSubConfig", "sample")] == ["`dict[str, float]`", "{}", "no"]
    assert rows[("LokiConfig", "labels")][1] == "{}"
    assert rows[("TelemetryConfig", "endpoint")][1] == '""'
    assert rows[("S3StateConfig", "endpoint_url")][1] == "null"
    assert rows[("SourcesConfig", "transform_salt_file")][1] == "*(secret)*"


def test_helm_values_config_uses_schema_defaults_not_example_overrides():
    # Helm values.yaml is merged into the deployed ConfigMap verbatim, so
    # optional fields with explicit defaults must emit their schema defaults
    # rather than opinionated Field(examples) overrides (e.g. PubSubConfig.sample
    # silently dropping 75% of ApiEventStream or S3 endpoint_url pointing at MinIO).
    text = configdoc.helm_values_config()
    doc = yaml.safe_load(text)["config"]

    assert doc["sources"]["pubsub"]["sample"] == {}
    assert "/event/ApiEventStream" not in text
    assert doc["sources"]["pubsub"]["topics"] == []
    assert doc["sources"]["apexlog"]["users"] == []
    assert doc["sink"]["loki"]["labels"] == {}
    assert doc["sink"]["loki"]["structured_metadata_fields"] == []
    assert doc["sink"]["loki"]["tenant_id"] is None
    assert doc["state"]["s3"]["endpoint_url"] is None
    assert doc["service"]["telemetry"]["endpoint"] == ""

    # Required placeholders and jwt_bearer default username stay usable.
    assert doc["salesforce"]["client_id"] == "${SF_CLIENT_ID}"
    assert doc["salesforce"]["username"] == "svc@example.com"
    assert doc["sink"]["loki"]["url"] == "${GC_LOKI}"


def test_fmt_scalar_quotes_dict_keys_with_yaml_indicators():
    # Dict keys containing YAML indicator characters (e.g. "*", ":", "#",
    # "{", "}", "[", "]", "!", "&", ",") must be quoted so the emitted YAML
    # round-trips cleanly through yaml.safe_load.
    fallback = {"*": "LATEST", "/event/LoginEventStream": "EARLIEST"}
    rendered = configdoc._fmt_scalar(fallback)
    assert '"*":' in rendered
    assert yaml.safe_load(rendered) == fallback

    tricky = {
        "/data/*": "LATEST",
        "a:b": "x:y",
        "k#1": "v#1",
        "k{1}": "v{1}",
        "k[0]": "v[0]",
        "!tag": "&anchor",
        "a,b": "c,d",
        'a"b': 'c"d',
        "yes": "true",
        "123": "456",
        "": "",
    }
    tricky_rendered = configdoc._fmt_scalar(tricky)
    assert yaml.safe_load(tricky_rendered) == tricky


def test_render_field_row_escapes_pipes_in_union_type():
    # A union type string contains "|" which would split Markdown table rows
    # unless escaped as "\|" in _render_field_row.
    class _UnionModel(BaseModel):
        value: str | int = Field(default="a", description="Either str or int.")

    row = configdoc._render_field_row("value", _UnionModel.model_fields["value"])
    assert r"`str \| int`" in row
    # Splitting on unescaped "|" only must yield 5 cells (Field..Description).
    unescaped_cells = re.split(r"(?<!\\)\|", row.strip("|"))
    assert len(unescaped_cells) == 5
