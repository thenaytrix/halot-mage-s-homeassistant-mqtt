"""
Extracts the unmasked Base64 authentication token sent by Halot Box
from a Windows netsh packet trace (.etl).
"""
import sys

etl_path = sys.argv[1] if len(sys.argv) > 1 else "halot.etl"
with open(etl_path, "rb") as f:
    data = f.read()

for i in range(len(data) - 10):
    if data[i] == 0x81 and 0x90 <= data[i + 1] <= 0xFD:
        length = data[i + 1] & 0x7F
        if i + 6 + length > len(data):
            continue
        mask = data[i + 2 : i + 6]
        masked = data[i + 6 : i + 6 + length]
        unmasked = bytes(b ^ mask[j % 4] for j, b in enumerate(masked))
        if b"GET_PRINT_STATUS" in unmasked or b"token" in unmasked:
            print("DECODED REQUEST:", unmasked.decode("utf-8", errors="replace"))
            break
