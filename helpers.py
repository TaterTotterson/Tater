"""Compatibility import for :mod:`tater.llm.runtime`. Implementation lives there."""
if __name__ == "__main__":
    from tater.llm.worker import main
    main()

from tater._compat import redirect_module as _redirect_module
_redirect_module(__name__, "tater.llm.runtime")
