# coding=utf-8
"""Fetch map layer resources, restricted to known layer hosts."""
import ipaddress
import logging
import re
import socket
from urllib.parse import urljoin, urlsplit

import requests
from django.conf import settings

from bims.models.basemap_layer import BaseMapLayer
from bims.models.location_context_group import LocationContextGroup
from bims.models.non_biodiversity_layer import NonBiodiversityLayer

logger = logging.getLogger(__name__)

# Hosts hardcoded in the frontend; keep in sync with the /bims_proxy/ and
# /get_feature/ usages in bims/static/js.
FRONTEND_LAYER_HOSTS = (
    'a.tile.opentopomap.org',
    'aerial.openstreetmap.org.za',
    'api.maptiler.com',
    'api.openrouteservice.org',
    'c.aerial.openstreetmap.org.za',
    'geoserver.bims.kartoza.com',
    'inwards.award.org.za',
    'maps.kartoza.com',
    'minisass.org',
    'tiles-eu.stadiamaps.com',
    'tiles.stadiamaps.com',
)
MAX_REDIRECTS = 3
DEFAULT_PORTS = {'http': 80, 'https': 443}

NETLOC_PATTERN = re.compile(r'[a-z0-9._-]+(:\d{1,5})?', re.IGNORECASE)


class LayerUrlNotAllowed(Exception):
    """The URL does not point to a known layer host."""


def normalize_url(url):
    """Restore the '//' that web servers collapse when a URL is in a path."""
    return re.sub(r'^(https?):/+', r'\1://', url.strip(), flags=re.IGNORECASE)


def _parse_endpoint(url):
    """Return (host, port); port is None for the default http(s) ports."""
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:
        return None
    if (
        parts.scheme not in DEFAULT_PORTS
        or not NETLOC_PATTERN.fullmatch(parts.netloc)
    ):
        return None
    if port in DEFAULT_PORTS.values():
        port = None
    return parts.hostname.rstrip('.'), port


def _trusted_endpoints():
    urls = [f'https://{host}' for host in FRONTEND_LAYER_HOSTS]
    urls += [f'https://{host}' for host in settings.LAYER_PROXY_ALLOWED_HOSTS]
    urls.append(getattr(settings, 'GEOSERVER_PUBLIC_LOCATION', None) or '')
    return {_parse_endpoint(url) for url in urls} - {None}


def _configured_endpoints():
    urls = set()
    for model, field in (
        (BaseMapLayer, 'url'),
        (NonBiodiversityLayer, 'wms_url'),
        (LocationContextGroup, 'wms_url'),
    ):
        urls.update(
            model.objects.order_by().values_list(field, flat=True).distinct())
    return {
        _parse_endpoint(normalize_url(url)) for url in urls if url
    } - {None}


def _resolves_to_public_address(host):
    try:
        results = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError):
        return False
    for result in results:
        address = ipaddress.ip_address(result[4][0].split('%')[0])
        address = getattr(address, 'ipv4_mapped', None) or address
        if not address.is_global or address.is_multicast:
            return False
    return bool(results)


def validate_layer_url(url):
    """Raise LayerUrlNotAllowed unless the URL is on a known layer host.

    Hosts coming from layer records must also resolve to public addresses.
    Internal hosts have to be trusted through the settings.
    """
    endpoint = _parse_endpoint(url)
    if endpoint is None:
        raise LayerUrlNotAllowed('Invalid layer URL')
    if endpoint in _trusted_endpoints():
        return
    if (
        endpoint in _configured_endpoints()
        and _resolves_to_public_address(endpoint[0])
    ):
        return
    logger.warning('Blocked layer request to %s:%s', *endpoint)
    raise LayerUrlNotAllowed('Layer host is not allowed')


def fetch_layer_url(url, timeout=5):
    """GET a layer URL, validating it and every redirect it leads to."""
    url = normalize_url(url)
    for _ in range(MAX_REDIRECTS + 1):
        validate_layer_url(url)
        response = requests.get(url, timeout=timeout, allow_redirects=False)
        if not response.is_redirect:
            return response
        url = urljoin(url, response.headers['location'])
    raise requests.exceptions.TooManyRedirects('Too many redirects')
