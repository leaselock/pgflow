#!/usr/bin/env python3
"""Serves the pgflow console outside docker: the static files in ui/web, and
/api/ proxied to PostgREST on the same origin (what deploy/nginx.conf does in
the docker stack).  Standard library only.

  serve.py --root ../web --api http://127.0.0.1:3000 --port 8080 [--host 127.0.0.1]
"""
import argparse
import http.server
import os
import socketserver
import sys
import urllib.error
import urllib.request

# headers that describe one hop, not the message
HOP = {'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
       'te', 'trailers', 'transfer-encoding', 'upgrade', 'host', 'content-length'}


class Handler(http.server.SimpleHTTPRequestHandler):
    api = None

    def log_message(self, fmt, *args):
        sys.stderr.write('%s %s\n' % (self.log_date_time_string(), fmt % args))

    # ------------------------------------------------------------- /api/
    def proxy(self):
        url = self.api + self.path[len('/api'):]
        length = int(self.headers.get('Content-Length') or 0)
        body = self.rfile.read(length) if length else None
        headers = {k: v for k, v in self.headers.items() if k.lower() not in HOP}
        headers['X-Forwarded-For'] = self.client_address[0]
        req = urllib.request.Request(url, data=body, headers=headers, method=self.command)
        try:
            resp = urllib.request.urlopen(req, timeout=300)
        except urllib.error.HTTPError as e:
            resp = e           # PostgREST errors carry a JSON body: pass it on
        except OSError as e:
            self.send_error(502, 'PostgREST is not reachable at %s (%s)' % (self.api, e))
            return
        data = resp.read()
        self.send_response(resp.status if hasattr(resp, 'status') else resp.code)
        for k, v in resp.headers.items():
            if k.lower() not in HOP:
                self.send_header(k, v)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(data)

    # ------------------------------------------------------------- static
    def static(self):
        path = self.translate_path(self.path)
        if not os.path.exists(path):
            self.path = '/index.html'      # client-side routes
        super().do_GET() if self.command == 'GET' else super().do_HEAD()

    def end_headers(self):
        if not self.path.startswith('/api/'):
            self.send_header('Cache-Control',
                             'public, max-age=604800' if self.path.startswith('/vendor/') else 'no-cache')
        super().end_headers()

    def route(self):
        if self.path.startswith('/api/'):
            self.proxy()
        elif self.command in ('GET', 'HEAD'):
            self.static()
        else:
            self.send_error(405)

    do_GET = do_HEAD = do_POST = do_PATCH = do_PUT = do_DELETE = do_OPTIONS = route


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--root', required=True)
    p.add_argument('--api', required=True)
    p.add_argument('--port', type=int, default=8080)
    p.add_argument('--host', default='127.0.0.1')
    a = p.parse_args()
    Handler.api = a.api.rstrip('/')
    os.chdir(a.root)
    with Server((a.host, a.port), Handler) as httpd:
        print('pgflow console on http://%s:%d (API %s)' % (a.host, a.port, Handler.api), flush=True)
        httpd.serve_forever()


if __name__ == '__main__':
    main()
