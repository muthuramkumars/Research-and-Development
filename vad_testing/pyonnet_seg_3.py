"""
Simple Voice Activity Detection (VAD) using pyannote/segmentation-3.0.

Usage:
    python pyonnet_seg_3.py path/to/audio.wav

Requirements:
    pip install "pyannote.audio>=3.1" torch torchaudio
    export HUGGINGFACE_ACCESS_TOKEN=hf_xxx   # must accept the model terms on HF Hub
"""

import os
import sys

import torch
from pyannote.audio import Model
from pyannote.audio.pipelines import VoiceActivityDetection


HF_TOKEN = os.environ.get("HUGGINGFACE_ACCESS_TOKEN", "HF_TOKEN_REMOVED")


def build_vad_pipeline() -> VoiceActivityDetection:
    """Load the segmentation-3.0 model and wrap it in a VAD pipeline."""
    model = Model.from_pretrained(
        "pyannote/segmentation-3.0",
        use_auth_token=HF_TOKEN,
    )

    if torch.cuda.is_available():
        model.to(torch.device("cuda"))

    pipeline = VoiceActivityDetection(segmentation=model)

    # Hyper-parameters that convert raw frame-level probabilities into
    # clean speech segments. These are the values recommended by the
    # pyannote authors for segmentation-3.0.
    pipeline.instantiate({
        # Any detected speech region shorter than this (in seconds) is dropped.
        "min_duration_on": 1.0,
        # Any silence gap shorter than this is absorbed into the surrounding
        # speech region (prevents over-fragmenting a sentence on brief pauses).
        "min_duration_off": 2.0,
    })
    return pipeline


def run_vad(audio_path: str) -> None:
    pipeline = build_vad_pipeline()

    # The pipeline returns a pyannote.core.Annotation whose timeline
    # contains every region classified as "speech".
    vad_result = pipeline(audio_path)

    print(f"\nVAD result for: {audio_path}\n")
    print(f"{'start (s)':>10}  {'end (s)':>10}  {'duration (s)':>12}")
    print("-" * 40)
    total_speech = 0.0
    for segment in vad_result.get_timeline().support():
        dur = segment.end - segment.start
        total_speech += dur
        print(f"{segment.start:10.2f}  {segment.end:10.2f}  {dur:12.2f}")
    print("-" * 40)
    print(f"Total speech time: {total_speech:.2f} s")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python pyonnet_seg_3.py <audio_file>")
        sys.exit(1)
    run_vad(sys.argv[1])
