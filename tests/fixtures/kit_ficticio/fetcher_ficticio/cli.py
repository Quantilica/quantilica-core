"""CLI autônoma do fetcher fictício."""

from quantilica.core.standalone import load_host_app, standalone_main

app, _PLUGIN_ERROR = load_host_app(f"{__package__}.plugin")


def main(argv: list[str] | None = None) -> None:
    standalone_main(app, _PLUGIN_ERROR, install_name="ficticio", argv=argv)
