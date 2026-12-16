"""Telegram file-part extraction. Keep the adapter contract fixture in sync."""

import hashlib

KINDS = (
    "photo",
    "animation",
    "video",
    "audio",
    "voice",
    "video_note",
    "document",
    "sticker",
)
DEFAULTS = {
    "photo": ("image/jpeg", "jpg"),
    "animation": ("video/mp4", "mp4"),
    "video": ("video/mp4", "mp4"),
    "audio": ("audio/mpeg", "mp3"),
    "voice": ("audio/ogg", "ogg"),
    "video_note": ("video/mp4", "mp4"),
    "document": ("application/octet-stream", "bin"),
    "sticker": ("image/webp", "webp"),
}


def _number(value):
    return value if type(value) is int and value > 0 else 0


def extract_media(data):
    for kind in KINDS:
        media = data.get(kind)
        if kind == "photo" and isinstance(media, list):
            candidates = [
                p
                for p in media
                if isinstance(p, dict) and isinstance(p.get("file_id"), str)
            ]
            media = max(
                candidates,
                key=lambda p: (
                    _number(p.get("width")) * _number(p.get("height")),
                    _number(p.get("file_size")),
                ),
                default=None,
            )
        if (
            not isinstance(media, dict)
            or not isinstance(media.get("file_id"), str)
            or not media["file_id"]
        ):
            continue
        mime, extension = DEFAULTS[kind]
        if kind == "sticker":
            if media.get("is_animated"):
                mime, extension = "application/x-tgsticker", "tgs"
            elif media.get("is_video"):
                mime, extension = "video/webm", "webm"
        filename = (
            str(media.get("file_name") or f"{kind}.{extension}")
            .replace("\\", "/")
            .rsplit("/", 1)[-1]
        )
        filename = "".join(c for c in filename if ord(c) >= 32 and ord(c) != 127)[:255]
        size = media.get("file_size")
        return {
            "key": hashlib.sha256(f"{kind}:{media['file_id']}".encode()).hexdigest(),
            "kind": kind,
            "platform_file_id": media["file_id"],
            "filename": filename or f"{kind}.{extension}",
            "content_type": media.get("mime_type") or mime,
            "declared_size": size if type(size) is int and size > 0 else None,
            "platform_metadata": {
                k: media[k]
                for k in (
                    "file_unique_id",
                    "width",
                    "height",
                    "duration",
                    "is_animated",
                    "is_video",
                )
                if k in media
            },
        }
    return None
