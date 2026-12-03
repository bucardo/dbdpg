#!perl

## Test DBI core non-blocking Async interface (PR #185) with DBD::Pg

use 5.008001;
use strict;
use warnings;
use Test::More;
use Time::HiRes qw(sleep);
use DBI;
require './t/dbdpg_test_setup.pl';
select(($|=1,select(STDERR),$|=1)[1]);

if (!defined &DBI::is_wouldblock) {
    plan skip_all => 'DBI core non-blocking Async support not available';
}

my $dbh = connect_database({AutoCommit => 1});

if (!$dbh) {
    plan skip_all => 'Connection to database failed, cannot continue testing';
}

plan tests => 14;

isnt($dbh, undef, 'Connected to database for DBI Async testing');

ok(eval { $dbh->{Async} = 1; 1 }, 'Setting Async => 1 on DBD::Pg dbh succeeds');
is($dbh->{Async}, 1, 'dbh->{Async} reads back as 1');

my @watcher_events;
$dbh->{AsyncWatcher} = {
    on_add    => sub { my ($fd, $mode) = @_; push @watcher_events, ['add', $fd, $mode] },
    on_remove => sub { my ($fd)        = @_; push @watcher_events, ['remove', $fd] },
};

my $sth = $dbh->prepare('SELECT 42 AS answer');
is($sth->{Async}, 1, 'Prepared sth inherits Async => 1 from dbh');

my $rv = $sth->execute();
is($rv, '0E0', 'Async execute returns 0E0 immediately');
ok(DBI::is_wouldblock($sth->err), 'Async execute sets DBI_ASYNC_WOULDBLOCK on sth->err');
is($sth->state, 'HYAS0', 'Async execute sets SQLSTATE HYAS0');
is($sth->{AsyncWantRead}, 1, 'AsyncWantRead is set after async execute');
is(scalar @watcher_events, 1, 'AsyncWatcher on_add fired once');
is($watcher_events[0][0], 'add', 'First watcher event is add');
is($watcher_events[0][1], $dbh->{pg_socket}, 'Watcher fd matches pg_socket');

my $ready_rv;
for (1 .. 100) {
    $ready_rv = $sth->_async_read_ready();
    last if !defined($ready_rv) || $ready_rv;
    sleep(0.01);
}

is($ready_rv, 1, '_async_read_ready returns row count once query completes');
ok(!$sth->{AsyncWantRead}, 'AsyncWantRead cleared after _async_read_ready completes');

my $row = $sth->fetch_async_row();
is_deeply($row, [42], 'fetch_async_row returns expected row');

$sth->finish();
$dbh->disconnect();
