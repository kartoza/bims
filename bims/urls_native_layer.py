# coding=utf-8
"""
Routes that shadow cloud_native_gis.urls, so this must be included before it.
"""
from django.urls import include, path
from rest_framework.routers import DefaultRouter
from rest_framework_nested.routers import NestedSimpleRouter

from bims.api_views.native_layer import (
    SecureContextAPIView,
    SecureLayerStyleViewSet,
    SecureLayerViewSet,
)

router = DefaultRouter()
router.register(
    r'layer', SecureLayerViewSet, basename='cloud-native-gis-layer'
)
layer_router = NestedSimpleRouter(router, r'layer', lookup='layer')
layer_router.register(
    'style', SecureLayerStyleViewSet, basename='cloud-native-gis-style'
)

urlpatterns = [
    path('api/', include(router.urls)),
    path('api/', include(layer_router.urls)),
    path('api/context/',
         SecureContextAPIView.as_view(),
         name='cloud-native-gis-context'),
]
