import asyncio
import importlib.util
import os
from pathlib import Path
import time
import unittest
from unittest.mock import MagicMock, patch

# Load separately so tests never require a live credential or contact Unsplash.
with patch.dict(os.environ, {'UNSPLASH_ACCESS_KEY': 'offline-test-only'}):
    spec = importlib.util.spec_from_file_location('proxy', Path(__file__).parents[1] / 'app/main.py')
    proxy = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(proxy)


class ImageQualityTests(unittest.TestCase):
    def setUp(self):
        self.redis = MagicMock()
        self.redis.exists.return_value = True
        self.redis.hlen.return_value = proxy.CACHE_SIZE
        self.redis.hgetall.return_value = {'photo': f'https://images.unsplash.com/photo?ixid=abc,{time.time()}'}
        self.cache = MagicMock()
        self.cache.hgetall.return_value = {}
        self.upstream = MagicMock()
        self.upstream.headers = {'Content-Type': 'image/jpeg'}
        self.upstream.content = b'\xff\xd8\xffbinary'
        self.upstream.__enter__.return_value = self.upstream
        self.patches = [patch.object(proxy, 'r', self.redis),
                        patch.object(proxy, 'image_cache', self.cache),
                        patch.object(proxy.requests, 'get', return_value=self.upstream)]
        self.get = None
        for p in self.patches:
            result = p.start()
            self.addCleanup(p.stop)
            self.get = result

    def test_low_miss_downloads_and_caches_binary_with_ttl(self):
        response = asyncio.run(proxy.get_desktop_image('low'))
        self.assertEqual(response.body, self.upstream.content)
        self.assertEqual(response.media_type, 'image/jpeg')
        url = self.get.call_args.args[0]
        self.assertIn('ixid=abc&w=960&h=540&fit=crop&q=60', url)
        pipe = self.cache.pipeline.return_value.__enter__.return_value
        key = self.cache.hgetall.call_args.args[0]
        pipe.hset.assert_called_once_with(key, mapping={'body': self.upstream.content, 'content_type': 'image/jpeg'})
        pipe.expire.assert_called_once_with(key, 3600)
        pipe.execute.assert_called_once()

    def test_low_hit_does_not_download(self):
        self.cache.hgetall.return_value = {b'body': b'\xff\xd8cached', b'content_type': b'image/jpeg'}
        response = asyncio.run(proxy.get_mobile_image('low'))
        self.assertEqual(response.body, b'\xff\xd8cached')
        self.get.assert_not_called()

    def test_desktop_and_mobile_cache_keys_are_distinct(self):
        asyncio.run(proxy.get_desktop_image('low'))
        desktop_key = self.cache.hgetall.call_args.args[0]
        asyncio.run(proxy.get_mobile_image('low'))
        self.assertNotEqual(desktop_key, self.cache.hgetall.call_args.args[0])
        self.assertIn('w=428&h=926&fit=crop&q=60', self.get.call_args.args[0])

    def test_high_defaults_preserve_dimensions_and_streaming(self):
        for endpoint, size in [(proxy.get_desktop_image, 'w=3840&h=2160'),
                               (proxy.get_mobile_image, 'w=1284&h=2778')]:
            response = asyncio.run(endpoint())
            self.assertIsInstance(response, proxy.StreamingResponse)
            self.assertIn(size, self.get.call_args.args[0])
            self.assertTrue(self.get.call_args.kwargs['stream'])
        self.cache.hgetall.assert_not_called()
        self.cache.pipeline.assert_not_called()

    def test_failed_download_does_not_cache(self):
        self.get.side_effect = proxy.requests.RequestException('upstream unavailable')
        with self.assertRaises(proxy.HTTPException) as error:
            asyncio.run(proxy.get_desktop_image('low'))
        self.assertEqual(error.exception.status_code, 500)
        self.cache.pipeline.assert_not_called()

    def test_debug_clear_also_removes_binary_cache(self):
        self.cache.scan_iter.return_value = [b'unsplash_low_image:v1:test']
        with patch.object(proxy, 'DEBUG_MODE', True):
            asyncio.run(proxy.debug_clear_cache())
        self.cache.delete.assert_called_once_with(b'unsplash_low_image:v1:test')

    def test_openapi_documents_quality_enum_and_default(self):
        schema = proxy.app.openapi()
        for path in ['/random/desktop', '/random/mobile']:
            param = schema['paths'][path]['get']['parameters'][0]
            self.assertEqual(param['name'], 'quality')
            self.assertEqual(param['schema']['enum'], ['high', 'low'])
            self.assertEqual(param['schema']['default'], 'high')


if __name__ == '__main__':
    unittest.main()
