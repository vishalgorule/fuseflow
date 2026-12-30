import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  ApiError,
  api,
  login,
  resetApiClientForTests,
  setSessionExpiredHandler,
} from './client';

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}

const session = {
  accessToken: 'access-1',
  refreshToken: 'refresh-1',
  expiresIn: 900,
  user: {
    userId: 'u1',
    username: 'admin',
    role: 'admin',
    namespaces: ['orders'],
    disabled: false,
  },
};

describe('API client', () => {
  const fetchMock = vi.fn();

  beforeEach(() => {
    resetApiClientForTests();
    fetchMock.mockReset();
    vi.stubGlobal('fetch', fetchMock);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('adds the bearer token to API calls after login', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse(session));
    await login('admin', 'secret');
    fetchMock.mockResolvedValueOnce(jsonResponse({ username: 'admin', role: 'admin' }));

    await api.get('/v1/auth/me');

    const [url, init] = fetchMock.mock.calls[1];
    expect(url).toBe('/v1/auth/me');
    expect(init.headers.Authorization).toBe('Bearer access-1');
  });

  it('refreshes once on 401 and retries the call', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse(session));
    await login('admin', 'secret');
    fetchMock
      .mockResolvedValueOnce(jsonResponse({ code: 'UNAUTHENTICATED', message: 'expired' }, 401))
      .mockResolvedValueOnce(jsonResponse({ ...session, accessToken: 'access-2', refreshToken: 'refresh-2' }))
      .mockResolvedValueOnce(jsonResponse({ executions: [], nextPageToken: null }));

    const result = await api.get<{ executions: unknown[] }>('/v1/namespaces/orders/executions');

    expect(result.executions).toEqual([]);
    expect(fetchMock.mock.calls[2][0]).toBe('/v1/auth/refresh');
    expect(JSON.parse(fetchMock.mock.calls[2][1].body)).toEqual({ refreshToken: 'refresh-1' });
    const retry = fetchMock.mock.calls[3];
    expect(retry[1].headers.Authorization).toBe('Bearer access-2');
  });

  it('calls the session-expired handler when refresh fails', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse(session));
    await login('admin', 'secret');
    const expired = vi.fn();
    setSessionExpiredHandler(expired);
    fetchMock
      .mockResolvedValueOnce(jsonResponse({ code: 'UNAUTHENTICATED', message: 'expired' }, 401))
      .mockResolvedValueOnce(jsonResponse({ code: 'UNAUTHENTICATED', message: 'bad refresh' }, 401));

    await expect(api.get('/v1/auth/me')).rejects.toMatchObject({ status: 401 });
    expect(expired).toHaveBeenCalledOnce();
  });

  it('maps the shared error body to ApiError', async () => {
    fetchMock.mockResolvedValueOnce(
      jsonResponse(
        { code: 'INVALID_ARGUMENT', message: 'bad query', requestId: 'req-7', details: {} },
        400,
      ),
    );

    try {
      await api.get('/v1/namespaces/orders/executions');
      throw new Error('Expected the call to fail');
    } catch (error) {
      expect(error).toBeInstanceOf(ApiError);
      expect(error).toMatchObject({
        status: 400,
        code: 'INVALID_ARGUMENT',
        message: 'bad query',
        requestId: 'req-7',
      });
    }
  });
});
