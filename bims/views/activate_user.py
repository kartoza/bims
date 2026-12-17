# coding=utf-8
from allauth.account.adapter import get_adapter
from django.contrib.auth import get_user_model
from django.contrib.auth.tokens import default_token_generator
from django.core.exceptions import ValidationError
from django.http import Http404, HttpResponseRedirect
from django.shortcuts import render, reverse
from django.utils.encoding import force_str
from django.utils.http import urlsafe_base64_decode


def _get_user_from_token(uidb64, token):
    try:
        user_id = force_str(urlsafe_base64_decode(uidb64))
        user = get_user_model().objects.get(pk=user_id)
    except (TypeError, ValueError, OverflowError,
            get_user_model().DoesNotExist):
        return None
    if user.is_active or not default_token_generator.check_token(user, token):
        return None
    return user


def activate_user(request, uidb64, token):
    user = _get_user_from_token(uidb64, token)
    if user is None:
        raise Http404('This activation link is invalid or has expired.')

    if request.method == 'POST':
        password1 = request.POST.get('password1', '')
        password2 = request.POST.get('password2', '')
        error = None
        if password1 != password2:
            error = 'Your password does not match.'
        else:
            try:
                get_adapter().clean_password(password1, user=user)
            except ValidationError as e:
                error = ' '.join(e.messages)
        if error:
            return render(request, 'activate_user.html', {'error': error})
        user.set_password(password1)
        user.is_active = True
        user.save()
        return HttpResponseRedirect(reverse('landing-page'))

    return render(request, 'activate_user.html')
