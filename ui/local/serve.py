#!/usr/bin/env python3
"""Serves the pgflow console outside docker: the static files in ui/web, and
/api/ proxied to PostgREST on the same origin (what deploy/nginx.conf does in
the docker stack).  Standard library only.

  serve.py --root ../web --api http://127.0.0.1:3000 --port 8080 [--host 127.0.0.1]
           [--cert cert.pem --key key.pem]

With --cert and --key it serves HTTPS instead of HTTP.  --cert is the
certificate chain (the server's certificate first, then intermediates, as
certbot's fullchain.pem); SIGHUP reloads both files, for renewals, without
dropping connections.
"""
import argparse
import http.server
import os
import signal
import socket
import socketserver
import ssl
import sys
import urllib.error
import urllib.request

# headers that describe one hop, not the message
HOP = {'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
       'te', 'trailers', 'transfer-encoding', 'upgrade', 'host', 'content-length'}


class Handler(http.server.SimpleHTTPRequestHandler):
    api = None

    # HTTP/1.1, so a browser keeps its connections open between requests:
    # under HTTP/1.0 each request opened a new connection, and over TLS paid a
    # handshake (a round trip or two) before it could start.  Every response
    # carries a Content-Length, which keep-alive needs.  An idle connection is
    # closed after `timeout` seconds, as each one holds a thread
    protocol_version = 'HTTP/1.1'
    timeout = 30

    def log_message(self, fmt, *args):
        sys.stderr.write('%s %s\n' % (self.log_date_time_string(), fmt % args))

    def log_error(self, fmt, *args):
        # an idle keep-alive connection timing out is routine
        if not fmt.startswith('Request timed out'):
            super().log_error(fmt, *args)

    # ------------------------------------------------------------- /api/
    def proxy(self):
        url = self.api + self.path[len('/api'):]
        if self.headers.get('Transfer-Encoding'):
            # a chunked body isn't read here, so it can't share the
            # connection with the next request
            self.close_connection = True
        length = int(self.headers.get('Content-Length') or 0)
        body = self.rfile.read(length) if length else None
        headers = {k: v for k, v in self.headers.items() if k.lower() not in HOP}
        headers['X-Forwarded-For'] = self.client_address[0]
        headers['X-Forwarded-Proto'] = 'https' if self.server.tls else 'http'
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
            # any request body is left unread: don't reuse the connection
            self.close_connection = True
            self.send_error(405)

    do_GET = do_HEAD = do_POST = do_PATCH = do_PUT = do_DELETE = do_OPTIONS = route


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    tls = None

    @staticmethod
    def tls_context(cert, key):
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(cert, key)
        return ctx

    def enable_tls(self, cert, key):
        self.tls = self.tls_context(cert, key)

    def reload_tls(self, cert, key):
        # a new context, swapped in only once it loads: reloading into the
        # live one can leave it half changed (a new certificate with the old
        # key fails every handshake)
        self.tls = self.tls_context(cert, key)

    def finish_request(self, request, client_address):
        # runs in the request's thread, so a slow or broken client can't
        # stall accept()
        if self.tls:
            request.settimeout(60)
            try:
                first = request.recv(1, socket.MSG_PEEK)
            except OSError:
                return
            if not first:
                return
            if first != b'\x16':           # not a TLS handshake: plain HTTP
                self.redirect_to_https(request)
                return
            request = self.tls.wrap_socket(request, server_side=True)
            request.settimeout(None)
        super().finish_request(request, client_address)

    def redirect_to_https(self, sock):
        # what nginx does (error_page 497): the same host, port and path.
        # 308, not 301: browsers follow a 301 for a POST with a GET and no
        # body, so a console page still open over http would call the API
        # without its arguments; a 308 repeats the method and body
        head = b''
        while b'\r\n\r\n' not in head and len(head) < 16384:
            chunk = sock.recv(4096)
            if not chunk:
                return
            head += chunk
        lines = head.split(b'\r\n')
        parts = lines[0].split(b' ')
        host = next((l.split(b':', 1)[1].strip() for l in lines[1:]
                     if l.lower().startswith(b'host:')), b'')
        if len(parts) != 3 or not host or not parts[1].startswith(b'/'):
            sock.sendall(b'HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n')
            return
        location = b'https://' + host + parts[1]
        sock.sendall(b'HTTP/1.1 308 Permanent Redirect\r\nLocation: ' + location +
                     b'\r\nContent-Length: 0\r\nConnection: close\r\n\r\n')

    def handle_error(self, request, client_address):
        # failed handshakes (plain HTTP on the HTTPS port, an untrusted
        # certificate, a scanner) are routine: one line, no traceback
        e = sys.exc_info()[1]
        if isinstance(e, (ssl.SSLError, ConnectionError, TimeoutError)):
            sys.stderr.write('%s: %s\n' % (client_address[0], e))
        else:
            super().handle_error(request, client_address)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--root', required=True)
    p.add_argument('--api', required=True)
    p.add_argument('--port', type=int, default=8080)
    p.add_argument('--host', default='127.0.0.1')
    p.add_argument('--cert', help='certificate chain (PEM): serve HTTPS')
    p.add_argument('--key', help='private key (PEM) for --cert')
    a = p.parse_args()
    if bool(a.cert) != bool(a.key):
        p.error('--cert and --key go together')
    Handler.api = a.api.rstrip('/')
    cert, key = (os.path.abspath(f) for f in (a.cert, a.key)) if a.cert else (None, None)
    os.chdir(a.root)
    with Server((a.host, a.port), Handler) as httpd:
        if cert:
            try:
                httpd.enable_tls(cert, key)
            except (OSError, ssl.SSLError) as e:
                sys.exit('can\'t load the certificate %s / key %s: %s' % (cert, key, e))

            def reload(signum, frame):
                # new connections get the new certificate; on failure keep
                # serving the old one
                try:
                    httpd.reload_tls(cert, key)
                    print('reloaded the certificate %s' % cert, flush=True)
                except (OSError, ssl.SSLError) as e:
                    print('certificate reload failed, keeping the old one: %s' % e, flush=True)
            signal.signal(signal.SIGHUP, reload)
        print('pgflow console on %s://%s:%d (API %s)'
              % ('https' if cert else 'http', a.host, a.port, Handler.api), flush=True)
        httpd.serve_forever()


if __name__ == '__main__':
    main()
