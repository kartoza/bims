import urllib.parse

import requests
from django.http import HttpResponse
from django.views.decorators.http import require_safe

from bims.utils.layer_proxy import LayerUrlNotAllowed, fetch_layer_url

ALLOWED_CONTENT_TYPES = (
    'image/',
    'application/json',
    'application/geo+json',
    'application/octet-stream',
    'application/vnd.',
    'application/x-protobuf',
    'application/protobuf',
    'application/xml',
    'application/gml+xml',
    'text/xml',
    'text/plain',
)


def _safe_content_type(content_type):
    if not content_type:
        return 'application/octet-stream'
    if content_type.strip().lower().startswith(ALLOWED_CONTENT_TYPES):
        return content_type
    return 'text/plain'


@require_safe
def proxy_request(request, path):
    """Serve map layers from the site's origin so the map can be printed."""
    if request.GET:
        path += '?' + urllib.parse.urlencode(
            list(request.GET.lists()),
            doseq=True, safe='/', quote_via=urllib.parse.quote)

    try:
        response = fetch_layer_url(path)
    except LayerUrlNotAllowed as e:
        return HttpResponse(str(e), status=403, content_type='text/plain')
    except requests.exceptions.Timeout:
        return HttpResponse(
            'The request timed out.', status=504, content_type='text/plain')
    except requests.exceptions.RequestException:
        return HttpResponse(
            'Unable to fetch the layer.',
            status=502, content_type='text/plain')

    proxied = HttpResponse(
        response.content,
        status=response.status_code,
        content_type=_safe_content_type(response.headers.get('content-type'))
    )
    # The body is third-party content on our origin: never let it run scripts.
    proxied['X-Content-Type-Options'] = 'nosniff'
    proxied['Content-Security-Policy'] = "default-src 'none'; sandbox"
    return proxied
