# coding=utf-8
import json
from django.http.response import HttpResponse, Http404
from rest_framework.exceptions import ValidationError
from rest_framework.response import Response
from rest_framework.views import APIView
from bims.models.boundary import Boundary
from bims.serializers.boundary_serializer import (
    BoundaryGeojsonSerializer
)


class BoundaryList(APIView):
    """API for listing boundary."""

    def get_boundary_tree(self, parent=None):
        boundaries_dict = []
        if parent:
            boundaries = Boundary.objects.filter(
                top_level_boundary=parent
            )
        else:
            boundaries = Boundary.objects.filter(
                top_level_boundary__isnull=True
            )
        for boundary in boundaries:
            boundaries_dict.append({
                'key': boundary.type.name,
                'value': boundary.id,
                'name': boundary.name,
                'children': self.get_boundary_tree(boundary)
            })

        return boundaries_dict

    def get(self, request, *args):
        try:
            boundary_parent = Boundary.objects.get(type__level=1)
        except (Boundary.DoesNotExist, Boundary.MultipleObjectsReturned):
            boundary_parent = None
        boundaries = self.get_boundary_tree(boundary_parent)
        return HttpResponse(json.dumps(list(boundaries)))


class BoundaryGeojson(APIView):
    """API for returning boundary geojson."""

    def get(self, request, *args):
        try:
            ids = json.loads(request.GET.get('ids') or '[]')
            ids = [int(boundary_id) for boundary_id in ids]
        except (ValueError, TypeError, OverflowError):
            raise ValidationError({'ids': 'Expected a JSON list of ids.'})
        boundaries = Boundary.objects.filter(id__in=ids)
        return Response(
            BoundaryGeojsonSerializer(boundaries, many=True).data)
