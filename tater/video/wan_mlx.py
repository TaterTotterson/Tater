"""Apple Silicon worker for the Wan 2.2 TI2V 5B decoder. Uses the original VAE weights.

Run outside Tater's process so cancellation and memory reclamation are the same
as for sd-cli. Tensors here are [time, height, width, channels].
"""

import sys
from pathlib import Path

import mlx.core as mx


class WanDecoder:
    def __init__(self, path: str, compact: bool):
        tensors = mx.load(path)
        self.compact = compact
        self.weights = {}
        self.history = {}
        for key, value in tensors.items():
            if not key.startswith(("decoder.", "conv2.")):
                continue
            if key.endswith(".weight"):
                if value.ndim == 5:
                    # A causal 3D filter is a 2D filter over stacked time slices.
                    out, channels, time, h, w = value.shape
                    value = value.transpose(0, 3, 4, 2, 1).reshape(out, h, w, time * channels)
                else:
                    value = value.transpose(0, 2, 3, 1)
            self.weights[key] = mx.contiguous(value)
        mx.eval(self.weights)

    def conv(self, x, name):
        weight = self.weights[name + ".weight"]
        if weight.shape[-1] == 3 * x.shape[-1]:
            # Carry exactly the two past feature maps needed by the causal kernel.
            prev = self.history.get(name)
            if prev is None:
                prev = mx.zeros((2, *x.shape[1:]), dtype=x.dtype)
            block = mx.concatenate((prev, x))
            # Materialize a compact copy so views don't retain entire batches.
            self.history[name] = mx.take(block, mx.array([block.shape[0] - 2, block.shape[0] - 1]), axis=0)
            x = mx.concatenate((block[:-2], block[1:-1], x), axis=-1)
        out = mx.conv2d(x, weight, padding=weight.shape[1] // 2) + self.weights[name + ".bias"]
        if self.compact:
            # Release intermediate tensors after each convolution instead of
            # retaining the graph for the entire upsampling stage.
            mx.eval(out, self.history)
        return out

    def norm(self, x, name):
        return mx.fast.rms_norm(x, self.weights[name + ".gamma"].reshape(-1), 1e-12)

    def activated(self, x, name):
        x = self.norm(x, name)
        return x * mx.sigmoid(x)

    def residual(self, x, name):
        prefix = name + ".residual."
        skip = self.conv(x, name + ".shortcut") if name + ".shortcut.weight" in self.weights else x
        y = self.conv(self.activated(x, prefix + "0"), prefix + "2")
        return skip + self.conv(self.activated(y, prefix + "3"), prefix + "6")

    def attention(self, x):
        t, h, w, c = x.shape
        prefix = "decoder.middle.1."
        qkv = self.conv(self.norm(x, prefix + "norm"), prefix + "to_qkv")
        q, k, v = mx.split(qkv.reshape(t, h * w, 3, c), 3, axis=2)
        q, k, v = (a.transpose(0, 2, 1, 3) for a in (q, k, v))
        y = mx.fast.scaled_dot_product_attention(q, k, v, scale=c ** -0.5)
        return x + self.conv(y.reshape(x.shape), prefix + "proj")

    def upsample(self, x, stage, first):
        base = f"decoder.upsamples.{stage}.upsamples."
        skip = x
        for i in range(3):
            x = self.residual(x, base + str(i))
        if stage == 3:
            return x

        # Stages 0 and 1 double time, except for the single anchor frame.
        t, h, w, c = x.shape
        if stage < 2 and not first:
            y = self.conv(x, base + "3.time_conv")
            x = y.reshape(t, h, w, 2, c).transpose(0, 3, 1, 2, 4).reshape(2 * t, h, w, c)
        x = self.conv(mx.repeat(mx.repeat(x, 2, axis=1), 2, axis=2), base + "3.resample.1")
        # Wan's residual upsampler duplicates channels before pixel shuffle.
        if skip.shape[-1] != c:
            skip = mx.repeat(skip.reshape(t, h, w, c, 2), 2, axis=-1)
            skip = skip.reshape(t, h, w, c, 2, 2).transpose(0, 1, 4, 2, 5, 3).reshape(t, h * 2, w * 2, c)
        else:
            skip = mx.repeat(mx.repeat(skip, 2, axis=1), 2, axis=2)
        if x.shape[0] != t:
            skip = mx.repeat(skip, 2, axis=0)
        return x + skip

    def decode(self, latents, first):
        x = self.conv(self.conv(latents, "conv2"), "decoder.conv1")
        x = self.residual(x, "decoder.middle.0")
        x = self.residual(self.attention(x), "decoder.middle.2")
        for stage in range(4):
            x = self.upsample(x, stage, first)
            mx.eval(x, self.history)
        x = self.conv(self.activated(x, "decoder.head.0"), "decoder.head.2")
        t, h, w, _ = x.shape
        rgb = x.reshape(t, h, w, 3, 2, 2).transpose(0, 1, 5, 2, 4, 3).reshape(t, h * 2, w * 2, 3)
        return mx.clip((rgb.astype(mx.float32) + 1) * 127.5 + 0.5, 0, 255).astype(mx.uint8)


def main(weights: str, mode: str) -> None:
    import numpy as np

    mx.set_cache_limit(512 * 1024**2)
    decoder = WanDecoder(weights, compact=mode == "compact")
    video = mx.load("latents.npy")[0].transpose(1, 2, 3, 0).astype(mx.float16)
    with Path("frames.rgb").open("wb") as stream:
        # Each latent after the anchor produces four RGB frames together.
        # Stream groups to disk so longer clips don't increase GPU memory.
        for start in range(video.shape[0]):
            rgb = decoder.decode(video[start:start + 1], first=start == 0)
            mx.eval(rgb, decoder.history)
            np.asarray(rgb).tofile(stream)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
