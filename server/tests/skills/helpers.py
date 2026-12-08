import io
import zipfile


def make_skill_zip(
    name: str = "my-skill",
    description: str = "Does things",
    extra: dict[str, bytes] | None = None,
    body: str = "# Body\n",
) -> bytes:
    files = {
        "SKILL.md": f"---\nname: {name}\ndescription: {description}\n---\n{body}".encode(),
        **(extra or {}),
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for path, content in files.items():
            zf.writestr(path, content)
    return buf.getvalue()
