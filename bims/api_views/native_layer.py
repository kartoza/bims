# coding=utf-8
"""
Secured versions of the cloud_native_gis APIs.

The package views allow any ORM lookup as a query param, let anonymous users
change styles and put query params into raw SQL, so these replace them.
"""
import re

from cloud_native_gis.api.context import ContextAPIView
from cloud_native_gis.api.layer import LayerStyleViewSet, LayerViewSet
from cloud_native_gis.models.layer import Layer
from django.core.exceptions import ValidationError
from rest_framework import status
from rest_framework.exceptions import ValidationError as APIValidationError
from rest_framework.permissions import SAFE_METHODS, BasePermission
from rest_framework.response import Response

LAYER_FILTERS = ['name', 'name__icontains', 'layer_type', 'is_ready']


class IsSuperUserOrReadOnly(BasePermission):

    def has_permission(self, request, view):
        return (
            request.method in SAFE_METHODS or request.user.is_superuser
        )


class SecureLayerViewSet(LayerViewSet):
    permission_classes = [IsSuperUserOrReadOnly]

    def get_queryset(self):
        filters = {
            key: value for key, value in self.request.GET.items()
            if key in LAYER_FILTERS
        }
        try:
            return self.queryset.filter(**filters)
        except ValidationError as e:
            raise APIValidationError(e.messages)


class SecureLayerStyleViewSet(LayerStyleViewSet):
    permission_classes = [IsSuperUserOrReadOnly]


class SecureContextAPIView(ContextAPIView):

    def get(self, request):
        if not re.fullmatch('[0-9]+', request.GET.get('srid', '4326')):
            return self._bad_request('Invalid srid')

        attributes = request.GET.get('attr', '')
        if attributes:
            try:
                layer = Layer.objects.filter(
                    unique_id=request.GET.get('key')).first()
            except ValidationError:
                layer = None
            if not layer or not set(attributes.split(',')).issubset(
                    layer.attribute_names):
                return self._bad_request('Invalid attr')

        return super().get(request)

    def _bad_request(self, message):
        return Response(message, status=status.HTTP_400_BAD_REQUEST)
