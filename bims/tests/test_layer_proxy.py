from unittest.mock import patch

import requests
from django.test import RequestFactory, override_settings
from django_tenants.test.cases import FastTenantTestCase

from bims.api_views.get_feature_info import GetFeatureInfo
from bims.models.non_biodiversity_layer import NonBiodiversityLayer
from bims.views.proxy import proxy_request

PUBLIC = [(2, 1, 6, '', ('93.184.216.34', 0))]
PRIVATE = [(2, 1, 6, '', ('169.254.169.254', 0))]


def upstream(body=b'ok', status=200, **headers):
    response = requests.Response()
    response.status_code = status
    response._content = body
    response.headers.update(
        {key.replace('_', '-'): value for key, value in headers.items()})
    return response


class LayerProxyTest(FastTenantTestCase):

    def setUp(self):
        # FastTenantTestCase ignores override_settings used on the class.
        overrides = override_settings(
            GEOSERVER_PUBLIC_LOCATION='http://localhost:63305/geoserver/',
            LAYER_PROXY_ALLOWED_HOSTS=['tiles.internal:8080'])
        overrides.enable()
        self.addCleanup(overrides.disable)
        NonBiodiversityLayer.objects.create(
            name='layer', wms_layer_name='layer',
            wms_url='https://wms.example.org/geoserver/wms')
        get = patch('bims.utils.layer_proxy.requests.get')
        dns = patch(
            'bims.utils.layer_proxy.socket.getaddrinfo', return_value=PUBLIC)
        self.get = get.start()
        self.dns = dns.start()
        self.addCleanup(get.stop)
        self.addCleanup(dns.stop)
        self.get.return_value = upstream(content_type='image/png')

    def proxy(self, path, params=None):
        return proxy_request(
            RequestFactory().get('/bims_proxy/', params or {}), path)

    def feature_info(self, source):
        return GetFeatureInfo.as_view()(
            RequestFactory().post('/get_feature/', {'layerSource': source}))

    def test_allowed_layer_hosts(self):
        for url in (
            'https://maps.kartoza.com/geoserver/wms',
            'https://wms.example.org/geoserver/wms',
            'http://wms.example.org/geoserver/wms',
            'http://localhost:63305/geoserver/wms',
            'http://tiles.internal:8080/1/2/3.png',
        ):
            with self.subTest(url=url):
                self.assertEqual(self.proxy(url).status_code, 200)
                self.assertEqual(self.get.call_args.args[0], url)

    def test_blocked_urls(self):
        for url in (
            'http://127.0.0.1/',
            'http://169.254.169.254/latest/meta-data/',
            'http://[::1]/',
            'http://localhost:6379/',
            'https://attacker.example/x.html',
            'https://maps.kartoza.com.attacker.example/',
            'https://maps.kartoza.com@attacker.example/',
            'https://attacker.example\\@maps.kartoza.com/',
            'https://maps.kartoza.com:22/',
            'file:///etc/passwd',
            'maps.kartoza.com/wms',
            '',
        ):
            with self.subTest(url=url):
                self.assertEqual(self.proxy(url).status_code, 403)
                self.assertEqual(self.feature_info(url).status_code, 400)
        self.get.assert_not_called()

    def test_configured_host_resolving_to_private_address_is_blocked(self):
        self.dns.return_value = PRIVATE
        response = self.proxy('https://wms.example.org/wms')
        self.assertEqual(response.status_code, 403)
        self.get.assert_not_called()

    def test_redirects_are_validated(self):
        self.get.side_effect = [
            upstream(status=302, location='http://169.254.169.254/')]
        response = self.proxy('https://maps.kartoza.com/wms')
        self.assertEqual(response.status_code, 403)
        self.assertEqual(self.get.call_count, 1)
        self.assertFalse(self.get.call_args.kwargs['allow_redirects'])

    def test_allowed_redirect_is_followed(self):
        self.get.side_effect = [
            upstream(status=301, location='https://maps.kartoza.com/wms'),
            upstream(content_type='image/png')]
        response = self.proxy('http://maps.kartoza.com/wms')
        self.assertEqual(response.status_code, 200)

    def test_redirect_loop_stops(self):
        self.get.return_value = upstream(status=302, location='/wms')
        response = self.proxy('https://maps.kartoza.com/wms')
        self.assertEqual(response.status_code, 502)

    def test_html_is_not_served_as_html(self):
        self.get.return_value = upstream(
            b'<script></script>', content_type='text/html')
        response = self.proxy('https://maps.kartoza.com/wms')
        self.assertEqual(response['Content-Type'], 'text/plain')
        self.assertEqual(response['X-Content-Type-Options'], 'nosniff')
        self.assertIn('sandbox', response['Content-Security-Policy'])

    def test_collapsed_slashes_and_query_are_preserved(self):
        self.proxy(
            'https:/maps.kartoza.com/wms',
            {'LAYERS': 'a:b', 'viewparams': 'where:x=1&y'})
        self.assertEqual(
            self.get.call_args.args[0],
            'https://maps.kartoza.com/wms'
            '?LAYERS=a%3Ab&viewparams=where%3Ax%3D1%26y')

    def test_upstream_errors_are_not_leaked(self):
        self.get.side_effect = requests.ConnectionError('10.0.0.5 refused')
        response = self.proxy('https://maps.kartoza.com/wms')
        self.assertEqual(response.status_code, 502)
        self.assertNotIn(b'10.0.0.5', response.content)

    def test_feature_info_strips_proxy_prefix(self):
        self.get.return_value = upstream(b'name = x')
        response = self.feature_info(
            '/bims_proxy/https://wms.example.org/wms?REQUEST=GetFeatureInfo')
        self.assertEqual(response.data['feature_data'], 'name = x')
        self.assertEqual(
            self.get.call_args.args[0],
            'https://wms.example.org/wms?REQUEST=GetFeatureInfo')
