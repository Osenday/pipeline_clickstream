"""Escritura atómica de landing: nunca debe quedar un archivo a medias."""

import pytest

from pipeline_clickstream.io_utils import sha256_file, write_atomic


def test_escritura_completa(tmp_path):
    p = tmp_path / "sub" / "a.jsonl"
    n = write_atomic(p, [b"uno\n", b"dos\n"])
    assert n == 8
    assert p.read_bytes() == b"uno\ndos\n"
    assert not (tmp_path / "sub" / "a.jsonl.tmp").exists()


def test_fallo_a_mitad_no_deja_archivo(tmp_path):
    p = tmp_path / "a.jsonl"

    def chunks():
        yield b"parcial\n"
        raise RuntimeError("se cayó el proceso")

    with pytest.raises(RuntimeError):
        write_atomic(p, chunks())
    assert not p.exists()
    assert not (tmp_path / "a.jsonl.tmp").exists()


def test_fallo_no_pisa_version_anterior(tmp_path):
    p = tmp_path / "a.jsonl"
    write_atomic(p, [b"bueno\n"])

    def chunks():
        yield b"malo"
        raise RuntimeError

    with pytest.raises(RuntimeError):
        write_atomic(p, chunks())
    assert p.read_bytes() == b"bueno\n"


def test_sha256_estable(tmp_path):
    p = tmp_path / "x"
    p.write_bytes(b"abc")
    assert sha256_file(p) == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
