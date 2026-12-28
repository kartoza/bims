define(['shared', 'backbone', 'underscore', 'jqueryUi',
    'jquery',
    'views/user_boundary',], function (Shared, Backbone, _, jqueryUi, $, UserBoundaryView) {
    return Backbone.View.extend({
        template: _.template($('#lasso-control-panel-template').html()),
        isEmpty: true,
        layer: null,
        source: null,
        polygonDraw: null,
        polygonCoordinates: null,
        layerId: null,
        searchResultCollection: null,
        displayed: false,
        polygonExist: false,
        maxSites: 10,
        minSites: 2,
        userBoundaryView: null,
        events: {
            'click .polygonal-lasso-tool': 'drawPolygon',
            'click .clear-lasso': 'clearLasso',
            'click .upload-polygon': 'uploadPolygon',
            'click .save-lasso': 'saveLasso',
            'click .load-lasso': 'loadLasso',
            'click .update-search': 'updateSearch',
            'click .merge-sites': 'mergeSitesModal',
            'click #merge-site-btn': 'confirmMergeSites',
            'click #merge-confirm-btn': 'mergeSites',
        },
        initialize: function (options) {
            _.bindAll(this, 'render');
            this.map = options.map;
            this.createPolygonInteraction();
            Shared.Dispatcher.on('search:finished', this.toggleMergeSites, this);
        },
        createPolygonInteraction: function () {
            let self = this;
            this.source = new ol.source.Vector({wrapX: false});
            this.layer = new ol.layer.Vector({
                source: self.source
            });
            this.polygonDraw = new ol.interaction.Draw({
                source: self.source,
                type: 'Polygon'
            });
            this.polygonDraw.on('drawend', function (evt) {
                // Zoom to extent
                let polygonExtent = evt.feature.getGeometry().getExtent();
                let transformedCoordinates = [];
                let coordinates = evt.feature.getGeometry().getCoordinates()[0];
                for (let i=0; i<coordinates.length; i++) {
                    let newCoord = ol.proj.transform(coordinates[i], ol.proj.get('EPSG:3857'), ol.proj.get('EPSG:4326'));
                    transformedCoordinates.push(newCoord);
                }
                self.polygonCoordinates = transformedCoordinates;
                self.polygonExist = true;
                self.$el.find('.update-search').removeClass('disabled');
                self.$el.find('.clear-lasso').removeClass('disabled');
                self.$el.find('.save-lasso').removeClass('disabled');
                Shared.Dispatcher.trigger('map:setPolygonDrawn', polygonExtent);
            });
            this.polygonDraw.on('drawstart', function () {
                self.source.clear();
            });
        },
        render: function () {
            this.$el.html(this.template());
            this.$el.hide();
            if (isSuperUser) {
                this.$el.find('.merge-sites').show();
            }
            this.userBoundaryView = new UserBoundaryView({
                map: this.map,
                parent: this
            });
            this.$el.append(this.userBoundaryView.render().$el);
            return this;
        },
        getPolygonCoordinates: function () {
            if (this.layerId) {
                return this.layerId;
            }
            if (this.polygonCoordinates) {
                return JSON.stringify(this.polygonCoordinates);
            }
            return '';
        },
        show: function () {
            this.$el.show();
            this.$el.find('.lasso-control-container').show();
            if (this.polygonExist) {
                this.$el.find('.update-search').removeClass('disabled');
                this.$el.find('.clear-lasso').removeClass('disabled');
                this.$el.find('.save-lasso').removeClass('disabled');
            } else {
                if (!Shared.CurrentState.SEARCH) {
                    this.$el.find('.update-search').addClass('disabled');
                }
                this.$el.find('.clear-lasso').addClass('disabled');
                this.$el.find('.save-lasso').addClass('disabled');
            }
            this.displayed = true;
        },
        hide: function () {
            this.$el.hide();
            this.$el.find('.lasso-control-container').hide();
            this.stopDrawing();
            this.displayed = false;
        },
        isDisplayed: function () {
            return this.displayed;
        },
        drawPolygon: function () {
            if (this.$el.find('.polygonal-lasso-tool').hasClass('selected')) {
                this.stopDrawing();
                return;
            } else {
                this.$el.find('.polygonal-lasso-tool').addClass('selected');
            }
            this.map.removeLayer(this.layer);
            this.map.addLayer(this.layer);
            this.map.addInteraction(this.polygonDraw);
            Shared.Dispatcher.trigger('map:toggleMapInteraction', true);
        },
        stopDrawing: function () {
            this.$el.find('.polygonal-lasso-tool').removeClass('selected');
            this.map.removeInteraction(this.polygonDraw);
            Shared.Dispatcher.trigger('map:toggleMapInteraction', false);
        },
        clearLayers: function () {
            this.layerId = null;
            this.map.removeLayer(this.layer);
            this.source.clear();
            this.polygonCoordinates = null;
            this.polygonExist = false;
            if (!Shared.CurrentState.SEARCH) {
                this.$el.find('.update-search').addClass('disabled');
            }
            this.$el.find('.clear-lasso').addClass('disabled');
            this.$el.find('.save-lasso').addClass('disabled');
            this.stopDrawing();
            Shared.Dispatcher.trigger('map:setPolygonDrawn', null);
        },
        clearLasso: function (evt) {
            if (evt) {
                let div = $(evt.target);
                if (div.hasClass('disabled')) {
                    return;
                }
            }
            this.clearLayers();
        },
        saveLasso: function (evt) {
            if (evt) {
                let div = $(evt.target);
                if (div.hasClass('disabled')) {
                    return;
                }
            }
            const features = this.source.getFeatures();
            const geojsonFormat = new ol.format.GeoJSON();
            const geojsonStr = geojsonFormat.writeFeatures(features);
            this.userBoundaryView.showSaveModal(geojsonStr);
        },
        loadLasso: function (evt) {
            if (evt) {
                let div = $(evt.target);
                if (div.hasClass('disabled')) {
                    return;
                }
            }
            this.userBoundaryView.showLoadModal();
        },
        loadPolygonById: function (id) {
            this.userBoundaryView.selectedSavedPolygon = id;
            this.userBoundaryView.loadPolygon(false);
        },
        drawGeojson: function (geojsonObject, fitToExtent = true) {
            this.clearLayers();
            let self = this;

            let properties = geojsonObject['properties'];
            let csr = properties['crs']
            let features = null;
            this.layerId = geojsonObject['id']

            if (csr !== 'EPSG:3857') {
                features = new ol.format.GeoJSON().readFeatures(geojsonObject, {
                    dataProjection: csr,
                    featureProjection: 'EPSG:3857'
                });
            } else {
                features = new ol.format.GeoJSON().readFeatures(geojsonObject);
            }

            this.map.removeLayer(this.layer);
            this.map.addLayer(this.layer);
            this.source.addFeatures(features);

            if (features.length > 0) {
                this.polygonExist = true;
                let feature = features[0]
                let polygonExtent = feature.getGeometry().getExtent()
                self.$el.find('.update-search').removeClass('disabled');
                self.$el.find('.clear-lasso').removeClass('disabled');
                if (!this.layerId) {
                    self.$el.find('.save-lasso').removeClass('disabled');
                }
                if (fitToExtent) {
                    Shared.Dispatcher.trigger('map:zoomToExtent', polygonExtent, false, false);
                    Shared.Dispatcher.trigger('map:setPolygonDrawn', polygonExtent);
                }
            } else {
                this.polygonExist = false;
            }
        },
        uploadPolygon: function () {
            localStorage.removeItem('last-map-upload')
            localStorage.setItem('last-map-upload', window.location.href);
            setTimeout(function () {
                location.href = '/upload-polygon';
            }, 100);
        },
        drawPolygonFromJSON: function (jsonCoordinates) {
            if (this.polygonExist) {
                return;
            }
            this.polygonCoordinates = JSON.parse(jsonCoordinates);
            let polyCoords = [];
            for (let i in this.polygonCoordinates) {
                let c = this.polygonCoordinates[i];
                polyCoords.push(ol.proj.transform(c, 'EPSG:4326', 'EPSG:3857'));
            }
            const feature = new ol.Feature({
                geometry: new ol.geom.Polygon([polyCoords])
            });
            this.map.removeLayer(this.layer);
            this.map.addLayer(this.layer);
            this.source.addFeature(feature);
            this.polygonExist = true;
        },
        updateSearch: function (evt) {
            let div = $(evt.target);
            if (div.hasClass('disabled')) {
                return;
            }
            Shared.Dispatcher.trigger('search:doSearch');
        },
        toggleMergeSites: function (status) {
            if (this.polygonExist && status && this.searchResultCollection.sitesData.length <= this.maxSites && this.searchResultCollection.sitesData.length >= this.minSites) {
                this.$el.find('.merge-sites').removeClass('disabled');
                return true;
            }
            this.$el.find('.merge-sites').addClass('disabled');
        },
        mergeSitesModal: function (evt) {
            const $modal = this.$el.find('#merge-sites-modal');
            const $sitesOptionContainer = $modal.find('#sites-selection');
            $sitesOptionContainer.html('');
            $.each(this.searchResultCollection.sitesData, function(index, value) {
                $sitesOptionContainer.append($('<option>').val(value['site_id']).text(value['name']));
            });
            $modal.modal('show');
        },
        confirmMergeSites: function (evt) {
            const $modal = this.$el.find('#merge-sites-modal');
            const $confirmModal = this.$el.find('#merge-sites-confirm-modal');
            const $selectedSite = $modal.find('#sites-selection option:selected');
            const selectedPrimarySite = $selectedSite.val();
            const secondarySites = this.searchResultCollection.sitesData.filter(
                function (data) {
                    return '' + data['site_id'] !== selectedPrimarySite
                }
            ).map(function(data) {
                return data['site_id'];
            })
            this.pendingMerge = {
                'primary_site': selectedPrimarySite,
                'merged_sites': secondarySites.join(','),
                'query_url': window.location.href
            }
            this.pendingMergeSiteName = $selectedSite.text();
            $confirmModal.find('.merge-primary-site-name').text(this.pendingMergeSiteName);
            $modal.one('hidden.bs.modal', function () {
                $confirmModal.modal('show');
            });
            $modal.modal('hide');
        },
        mergeSites: function (evt) {
            const $confirmModal = this.$el.find('#merge-sites-confirm-modal');
            const $confirmButton = $confirmModal.find('#merge-confirm-btn');
            const $buttons = $confirmModal.find('#merge-confirm-btn, #merge-cancel-btn');
            const siteName = _.escape(this.pendingMergeSiteName);
            const resetButtons = function () {
                $buttons.prop('disabled', false);
                $confirmButton.html('Merge');
            };
            // Show loading...
            $buttons.prop('disabled', true);
            $confirmButton.html(
                '<img src="/static/img/small-loading.svg" width="20" style="filter: brightness(104%) contrast(97%);" alt="Loading view">'
            )
            $.ajax({
                url: '/api/merge-sites/',
                type: 'PUT',
                data: this.pendingMerge,
                headers: {"X-CSRFToken": csrfmiddlewaretoken},
                success: function (result) {
                    resetButtons();
                    // Open after the confirm modal is gone so the backdrops don't clash
                    $confirmModal.one('hidden.bs.modal', function () {
                        $('#alertModalBody').html(
                            `Sites merged successfully: ${result['sites_removed']} site(s) merged into <b>${siteName}</b>.` +
                            `<br/><br/>To see the updated results, clear the cache using the <b>Clear Cache</b> button on the <a href="/admin/" target="_blank">admin page</a>.`
                        );
                        $('#alertModal').modal('show');
                    });
                    $confirmModal.modal('hide');
                    Shared.Dispatcher.trigger('search:doSearch');
                },
                error: function (e) {
                    alert(e.responseText);
                    resetButtons();
                }
            });
        }
    })
});
