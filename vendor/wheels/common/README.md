# MoviePy / Pillow compatibility wheel

`moviepy-2.2.1+tater.1-py3-none-any.whl` is a metadata-only repack of the
unmodified official MoviePy 2.2.1 Python implementation. The official dependency
ceiling `pillow<12.0,>=9.2.0` prevented installing Pillow's security fixes. This
build uses `pillow<14,>=13.0.0`, identifies itself with a local version, and
regenerates wheel RECORD hashes. MoviePy's implementation and license remain
unchanged.

Official upstream wheel SHA256:
`6b56803fec2ac54b557404126ac1160e65448e03798fa282bd23e8fab3795060`

Tater wheel SHA256:
`e24197260f94ea2b86d1a0bc5c46f288defb52697630c587883f083731f9b5b4`

Rebuild with `python scripts/build_moviepy_compat_wheel.py`. The script checks
the official wheel checksum before applying the explicit metadata edits and
uses deterministic archive timestamps. `scripts/test_security_dependency_smoke.py`
exercises PNG decoding, ImageSequenceClip, Pillow resizing, and MP4 output with
the patched dependency set.

Remove this compatibility wheel when an official MoviePy release supports the
patched Pillow range and the same checks pass. Dependency audits map this local
version back to upstream MoviePy 2.2.1 because its implementation is identical.
