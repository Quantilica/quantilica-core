"""Lake fictício: o conversor que o kit consulta."""


class _Conversor:
    source_id = "ficticio"

    def datasets(self) -> list[str]:
        return ["tabela-a"]

    def convert(self, input_dir, lake_dir, *, datasets=None, force=False):
        return None


converter = _Conversor()
