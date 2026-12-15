from typing import Final

from std import _decode

type Recoverable[T] = _decode.Recoverable[T]
decoded_json: Final = _decode.decoded_json
decoded_toml: Final = _decode.decoded_toml
encoded_json: Final = _decode.encoded_json
encoded_toml: Final = _decode.encoded_toml
validated: Final = _decode.validated
