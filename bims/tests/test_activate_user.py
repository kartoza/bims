from django.contrib.auth import get_user_model
from django.contrib.auth.tokens import default_token_generator
from django_tenants.test.cases import FastTenantTestCase
from django_tenants.test.client import TenantClient
from django.urls import reverse
from django.utils.encoding import force_bytes
from django.utils.http import urlsafe_base64_encode


class TestActivateUser(FastTenantTestCase):
    def setUp(self):
        super().setUp()
        self.client = TenantClient(self.tenant)
        self.user = get_user_model().objects.create_user(
            username='new_person', email='new@example.com',
            password='Initial-Pass-123!', is_active=False)
        self.uid = urlsafe_base64_encode(force_bytes(self.user.pk))
        self.token = default_token_generator.make_token(self.user)
        self.url = reverse('activate-user', kwargs={
            'uidb64': self.uid, 'token': self.token})

    def test_username_url_no_longer_works(self):
        res = self.client.post('/activate-user/new_person/', {
            'password1': 'Strong-Pass-9876!',
            'password2': 'Strong-Pass-9876!'})
        self.assertEqual(res.status_code, 404)
        self.user.refresh_from_db()
        self.assertFalse(self.user.is_active)

    def test_invalid_token_rejected(self):
        url = reverse('activate-user', kwargs={
            'uidb64': self.uid, 'token': 'abc-123456'})
        res = self.client.post(url, {
            'password1': 'Strong-Pass-9876!',
            'password2': 'Strong-Pass-9876!'})
        self.assertEqual(res.status_code, 404)
        self.user.refresh_from_db()
        self.assertFalse(self.user.is_active)

    def test_weak_password_rejected(self):
        res = self.client.post(self.url, {
            'password1': 'short', 'password2': 'short'})
        self.assertEqual(res.status_code, 200)
        self.user.refresh_from_db()
        self.assertFalse(self.user.is_active)

    def test_valid_token_activates_once(self):
        data = {'password1': 'Strong-Pass-9876!',
                'password2': 'Strong-Pass-9876!'}
        res = self.client.post(self.url, data)
        self.assertEqual(res.status_code, 302)
        self.user.refresh_from_db()
        self.assertTrue(self.user.is_active)
        self.assertTrue(self.user.check_password('Strong-Pass-9876!'))
        self.assertEqual(self.client.post(self.url, data).status_code, 404)

    def test_active_user_cannot_be_reset(self):
        self.user.is_active = True
        self.user.save()
        res = self.client.post(self.url, {
            'password1': 'Strong-Pass-9876!',
            'password2': 'Strong-Pass-9876!'})
        self.assertEqual(res.status_code, 404)


class TestModeratorContacted(FastTenantTestCase):
    def setUp(self):
        super().setUp()
        self.client = TenantClient(self.tenant)
        self.user = get_user_model().objects.create_user(
            username='pending', email='pending@example.com',
            password='x', is_active=False)

    def test_requires_matching_session(self):
        url = reverse('moderator_contacted',
                      kwargs={'inactive_user': self.user.id})
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_shown_after_signup_in_same_session(self):
        session = self.client.session
        session['moderation_user_id'] = self.user.id
        session.save()
        url = reverse('moderator_contacted',
                      kwargs={'inactive_user': self.user.id})
        self.assertEqual(self.client.get(url).status_code, 200)
