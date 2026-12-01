import json
import os
import sys
import time

# Force UTF-8 for Windows pipes.
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

import torch
from safetensors.torch import load_file
from tsfm_public.models.tinytimemixer import TinyTimeMixerForPrediction
from tsfm_public.models.tinytimemixer.configuration_tinytimemixer import TinyTimeMixerConfig


def find_model_dir():
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(here, "..", "..", "models", "granite-ttm"),
        os.path.join(here, "..", "..", "..", "ai", "models", "granite-ttm"),
        os.path.join("ai", "models", "granite-ttm"),
        os.path.join("..", "ai", "models", "granite-ttm"),
        "C:/Users/qixua/Desktop/OCN/ai/models/granite-ttm",
    ]
    for candidate in candidates:
        candidate = os.path.normpath(candidate)
        if os.path.exists(os.path.join(candidate, "config.json")):
            return candidate
    raise FileNotFoundError("granite-ttm model directory with config.json not found")


class OcnTtmAdapter:
    def __init__(self):
        self.model = None
        self.load_duration_ms = 0.0

    def load(self):
        if self.model is not None:
            return
        start = time.time()
        self.device = "cuda" if torch.cuda.is_available() else "cpu"
        model_dir = find_model_dir()
        config = TinyTimeMixerConfig.from_pretrained(model_dir)
        self.model = TinyTimeMixerForPrediction(config)
        state = load_file(os.path.join(model_dir, "model", "model.safetensors"))
        self.model.load_state_dict(state)
        self.model.to(self.device)
        self.model.eval()
        self.load_duration_ms = (time.time() - start) * 1000.0

    def predict(self, history):
        if self.model is None:
            raise RuntimeError("Model not loaded")
        if len(history) != 512:
            raise ValueError(f"Expected 512 context points, got {len(history)}")

        start = time.time()
        context = torch.tensor(history, dtype=torch.float32).reshape(1, 512, 1).to(self.device)
        with torch.no_grad():
            output = self.model(past_values=context)
        prediction = output.prediction_outputs.reshape(-1)[:96].tolist()
        latency_ms = (time.time() - start) * 1000.0
        return [float(value) for value in prediction], latency_ms


def main():
    adapter = OcnTtmAdapter()
    try:
        adapter.load()
    except Exception as error:
        print(json.dumps({"status": "error", "message": f"Failed to load model: {error}"}))
        sys.exit(1)

    for line in sys.stdin:
        try:
            request = json.loads(line)
            command = request.get("command")
            if command == "predict":
                prediction, latency_ms = adapter.predict(request.get("history"))
                print(json.dumps({
                    "status": "success",
                    "prediction": prediction,
                    "latency_ms": latency_ms,
                    "load_time_s": adapter.load_duration_ms / 1000.0,
                }))
            elif command == "status":
                print(json.dumps({
                    "status": "success",
                    "loaded": True,
                    "model": "granite-timeseries-ttm-r2",
                    "load_time_s": adapter.load_duration_ms / 1000.0,
                }))
            elif command == "exit":
                break
            else:
                print(json.dumps({"status": "error", "message": "Unknown command"}))
            sys.stdout.flush()
        except Exception as error:
            print(json.dumps({"status": "error", "message": str(error)}))
            sys.stdout.flush()


if __name__ == "__main__":
    main()
