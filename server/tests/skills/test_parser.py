import io
import stat
import zipfile

import pytest

from box_elephant.errors import Invalid, TooLarge
from box_elephant.skills.parser import parse_skill_zip

SKILL_MD = b"---\nname: my-skill\ndescription: Does things\n---\n# Body\n\nHello\n"


def make_zip(files: dict[str, bytes], order: list[str] | None = None) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for path in order or list(files):
            zf.writestr(path, files[path])
    return buf.getvalue()


def skill_md(fm: str) -> bytes:
    return f"---\n{fm}\n---\nbody\n".encode()


def test_parses_minimal_skill():
    p = parse_skill_zip(make_zip({"SKILL.md": SKILL_MD}))
    assert p.name == "my-skill"
    assert p.description == "Does things"
    assert p.instructions == "# Body\n\nHello\n"
    assert p.frontmatter == {"name": "my-skill", "description": "Does things"}
    assert set(p.files) == {"SKILL.md"}
    assert p.size_bytes == len(SKILL_MD)


def test_strips_single_top_level_directory():
    p = parse_skill_zip(make_zip({"my-skill/SKILL.md": SKILL_MD, "my-skill/references/g.md": b"x"}))
    assert set(p.files) == {"SKILL.md", "references/g.md"}


def test_hash_is_order_independent_and_content_sensitive():
    files = {"SKILL.md": SKILL_MD, "a.txt": b"aaa", "b/c.txt": b"ccc"}
    h1 = parse_skill_zip(make_zip(files)).content_hash
    h2 = parse_skill_zip(make_zip(files, order=["b/c.txt", "SKILL.md", "a.txt"])).content_hash
    h3 = parse_skill_zip(make_zip({**files, "a.txt": b"aab"})).content_hash
    assert h1 == h2 != h3
    assert len(h1) == 64


def test_content_hash_formula():
    import hashlib

    p = parse_skill_zip(make_zip({"SKILL.md": SKILL_MD}))
    h = hashlib.sha256()
    h.update(b"SKILL.md\0" + hashlib.sha256(SKILL_MD).hexdigest().encode() + b"\n")
    assert p.content_hash == h.hexdigest()


@pytest.mark.parametrize(
    "data",
    [b"", b"hello", make_zip({"SKILL.md": SKILL_MD, "x": b"y" * 5000})[:-60]],
    ids=["empty", "garbage", "truncated"],
)
def test_not_a_zip(data):
    with pytest.raises(Invalid) as e:
        parse_skill_zip(data)
    assert e.value.detail == "not a valid zip file"


def test_corrupt_entry_is_invalid_not_500():
    data = bytearray(make_zip({"SKILL.md": SKILL_MD * 50}))
    data[40:60] = b"\xff" * 20  # damage the compressed stream
    with pytest.raises(Invalid) as e:
        parse_skill_zip(bytes(data))
    assert e.value.detail == "not a valid zip file"


def test_missing_skill_md():
    with pytest.raises(Invalid) as e:
        parse_skill_zip(make_zip({"README.md": b"x"}))
    assert e.value.detail == "SKILL.md not found"


def test_skill_md_not_utf8():
    with pytest.raises(Invalid) as e:
        parse_skill_zip(make_zip({"SKILL.md": b"---\nname: a\n---\n\xff\xfe"}))
    assert e.value.detail == "SKILL.md is not valid UTF-8"


@pytest.mark.parametrize(
    "content",
    [b"# no frontmatter\n", b"---\n- a\n- b\n---\nbody", b"---\nname: [unclosed\n---\nbody"],
    ids=["none", "list", "yaml-error"],
)
def test_invalid_frontmatter(content):
    with pytest.raises(Invalid) as e:
        parse_skill_zip(make_zip({"SKILL.md": content}))
    assert e.value.detail == "invalid frontmatter"


@pytest.mark.parametrize(
    "fm,detail",
    [
        ("name: My Skill\ndescription: d", "invalid skill name"),
        ("name: a_b\ndescription: d", "invalid skill name"),
        ('name: ""\ndescription: d', "invalid skill name"),
        (f"name: {'a' * 65}\ndescription: d", "invalid skill name"),
        ("description: d", "invalid skill name"),
        ("name: 5\ndescription: d", "invalid skill name"),
        ("name: ok", "invalid skill description"),
        ('name: ok\ndescription: ""', "invalid skill description"),
        (f"name: ok\ndescription: {'d' * 1025}", "invalid skill description"),
        ("name: ok\ndescription: 5", "invalid skill description"),
    ],
)
def test_name_and_description_rules(fm, detail):
    with pytest.raises(Invalid) as e:
        parse_skill_zip(make_zip({"SKILL.md": skill_md(fm)}))
    assert e.value.detail == detail


@pytest.mark.parametrize(
    "path", ["../evil", "/abs/path", "a/../../b", "a\\b", "a//b", "./a"], ids=lambda p: repr(p)
)
def test_unsafe_paths(path):
    with pytest.raises(Invalid) as e:
        parse_skill_zip(make_zip({"SKILL.md": SKILL_MD, path: b"x"}))
    assert e.value.detail.startswith("invalid path:")


@pytest.mark.filterwarnings("ignore:Duplicate name")
def test_duplicate_paths_are_rejected():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("SKILL.md", SKILL_MD)
        zf.writestr("a.txt", b"1")
        zf.writestr("a.txt", b"2")
    with pytest.raises(Invalid) as e:
        parse_skill_zip(buf.getvalue())
    assert e.value.detail.startswith("invalid path:")


def test_symlink_entry_is_rejected():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("SKILL.md", SKILL_MD)
        info = zipfile.ZipInfo("link")
        info.external_attr = (stat.S_IFLNK | 0o777) << 16
        zf.writestr(info, "/etc/passwd")
    with pytest.raises(Invalid) as e:
        parse_skill_zip(buf.getvalue())
    assert e.value.detail == "invalid path: link"


def test_directory_entries_are_skipped():
    p = parse_skill_zip(make_zip({"SKILL.md": SKILL_MD, "scripts/": b""}))
    assert set(p.files) == {"SKILL.md"}


def test_too_many_files():
    files = {"SKILL.md": SKILL_MD, **{f"f{i}": b"x" for i in range(200)}}
    with pytest.raises(Invalid) as e:
        parse_skill_zip(make_zip(files))
    assert e.value.detail == "too many files"


def test_zip_bomb_is_stopped_by_streaming_limit():
    data = make_zip({"SKILL.md": SKILL_MD, "zeros.bin": bytes(6 * 1024 * 1024)})
    assert len(data) < 100_000
    with pytest.raises(TooLarge) as e:
        parse_skill_zip(data)
    assert e.value.detail == "skill is too large"


def test_yaml_is_loaded_safely():
    md = b'---\nname: !!python/object/apply:os.system ["true"]\ndescription: d\n---\nx'
    with pytest.raises(Invalid) as e:
        parse_skill_zip(make_zip({"SKILL.md": md}))
    assert e.value.detail == "invalid frontmatter"


def test_nul_in_path_is_rejected():
    # zipfile cuts names at NUL when writing, so patch the raw archive instead.
    data = make_zip({"SKILL.md": SKILL_MD, "a_b": b"x"}).replace(b"a_b", b"a\0b")
    with pytest.raises(Invalid) as e:
        parse_skill_zip(data)
    assert e.value.detail.startswith("invalid path:")


@pytest.mark.parametrize("method", [zipfile.ZIP_BZIP2, zipfile.ZIP_LZMA])
def test_bzip2_and_lzma_entries_are_rejected_by_method(method):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", method) as zf:
        zf.writestr("SKILL.md", SKILL_MD)
    with pytest.raises(Invalid) as e:
        parse_skill_zip(buf.getvalue())
    assert e.value.detail == "not a valid zip file"


def test_yaml_dates_are_stored_as_strings_but_nan_is_rejected():
    ok = skill_md("name: ok\ndescription: d\ndate: 2025-01-01")
    assert parse_skill_zip(make_zip({"SKILL.md": ok})).frontmatter["date"] == "2025-01-01"
    with pytest.raises(Invalid):
        parse_skill_zip(make_zip({"SKILL.md": skill_md("name: ok\ndescription: d\nx: .nan")}))


def test_nul_in_skill_md_body_is_rejected():
    with pytest.raises(Invalid) as e:
        parse_skill_zip(make_zip({"SKILL.md": SKILL_MD + b"a\x00b"}))
    assert e.value.detail == "invalid SKILL.md"


def test_nul_in_frontmatter_is_rejected():
    # YAML "\0" escape: no NUL byte in the file, but one in the parsed value.
    fm = 'name: my-skill\ndescription: Does things\nextra: "a\\0b"'
    with pytest.raises(Invalid) as e:
        parse_skill_zip(make_zip({"SKILL.md": skill_md(fm)}))
    assert e.value.detail == "invalid frontmatter"


def test_literal_backslash_u0000_in_frontmatter_is_fine():
    fm = "name: my-skill\ndescription: Does things\nextra: 'a\\u0000b'"
    assert parse_skill_zip(make_zip({"SKILL.md": skill_md(fm)})).frontmatter["extra"] == (
        "a\\u0000b"
    )
