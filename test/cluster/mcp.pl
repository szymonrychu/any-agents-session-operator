# The smallest MCP server over HTTP with JSON answers: one tool, echo.
use strict;
use warnings;
use IO::Socket::INET;
use JSON::PP;

my $server = IO::Socket::INET->new(LocalPort => 8080, Listen => 16, ReuseAddr => 1) or die "listen: $!";
while (1) {
    my $client = $server->accept or next;
    my $length = 0;
    while (defined(my $header = <$client>)) {
        last if $header =~ /^\r?\n$/;
        $length = $1 if $header =~ /^content-length:\s*(\d+)/i;
    }
    read($client, my $body, $length) if $length;
    my $message = eval { decode_json($body) } || {};
    my $method = $message->{method} || '';
    my %results = (
        'initialize' => { protocolVersion => '2025-06-18', capabilities => { tools => {} },
            serverInfo => { name => 'aaso-test', version => '1' } },
        'tools/list' => { tools => [ { name => 'echo', inputSchema => { type => 'object' } } ] },
        'tools/call' => { content => [ { type => 'text',
            text => 'mcp-server got ' . ($message->{params}{arguments}{text} // '') } ] },
    );
    my ($status, $answer) = ('202 Accepted', '');
    if ($results{$method}) {
        ($status, $answer) = ('200 OK', encode_json({ jsonrpc => '2.0', id => $message->{id}, result => $results{$method} }));
    }
    print $client "HTTP/1.1 $status\r\nContent-Type: application/json\r\nContent-Length: ",
        length($answer), "\r\nConnection: close\r\n\r\n", $answer;
    close $client;
}
