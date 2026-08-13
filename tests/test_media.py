from voiceweave.media import pcm16_to_pcmu, pcmu_to_pcm16


def test_pcmu_pcm16_conversion_has_expected_shape():
    pcm = b"\x00\x00\xff\x7f\x00\x80"
    encoded = pcm16_to_pcmu(pcm)
    decoded = pcmu_to_pcm16(encoded)
    assert len(encoded) == 3
    assert len(decoded) == len(pcm)
