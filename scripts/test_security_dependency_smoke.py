"""Exercise APIs used by Tater after coordinated security dependency updates."""
import io
from pathlib import Path
import tempfile
import unittest


class DependencySmokeTests(unittest.TestCase):
    def test_image_and_existing_moviepy_video_api(self):
        import numpy as np
        from PIL import Image
        from moviepy.video.io.ImageSequenceClip import ImageSequenceClip
        from moviepy.video.fx.Resize import Resize
        image=Image.new('RGB',(32,32),(210,80,20))
        stream=io.BytesIO();image.save(stream,format='PNG');stream.seek(0)
        decoded=np.array(Image.open(stream).convert('RGB'))
        clip=ImageSequenceClip([decoded,decoded],fps=5).with_effects([Resize((24,24))])
        with tempfile.TemporaryDirectory() as directory:
            target=Path(directory)/'clip.mp4'
            clip.write_videofile(str(target),codec='libx264',audio=False,logger=None)
            self.assertGreater(target.stat().st_size,100)
        clip.close()

    def test_document_and_html_apis(self):
        from pypdf import PdfReader,PdfWriter
        from bs4 import BeautifulSoup
        writer=PdfWriter();writer.add_blank_page(width=100,height=100)
        stream=io.BytesIO();writer.write(stream);stream.seek(0)
        self.assertEqual(len(PdfReader(stream).pages),1)
        self.assertEqual(BeautifulSoup('<main><p class="entry">Test</p></main>','html.parser').select_one('main .entry').get_text(),'Test')

    def test_crypto_and_tls_packages(self):
        from cryptography.fernet import Fernet
        import OpenSSL
        f=Fernet(Fernet.generate_key())
        self.assertEqual(f.decrypt(f.encrypt(b'private account data')),b'private account data')
        self.assertTrue(OpenSSL.SSL.Context)

    def test_voice_identity_torch_and_tts_interfaces(self):
        import torch,torchaudio,torchvision
        from transformers import Wav2Vec2BertConfig,Wav2Vec2BertModel,SeamlessM4TFeatureExtractor
        from funasr import AutoModel
        from pocket_tts import TTSModel
        config=Wav2Vec2BertConfig(hidden_size=16,num_hidden_layers=1,num_attention_heads=2,intermediate_size=32,conv_depthwise_kernel_size=3)
        model=Wav2Vec2BertModel(config).eval()
        with torch.inference_mode():
            result=model(torch.randn(1,30,160))
        self.assertEqual(tuple(result.last_hidden_state.shape),(1,30,16))
        self.assertTrue(callable(AutoModel));self.assertTrue(callable(TTSModel.load_model))
        self.assertTrue(callable(SeamlessM4TFeatureExtractor));self.assertTrue(torchaudio.__version__);self.assertTrue(torchvision.__version__)


if __name__=='__main__': unittest.main()
