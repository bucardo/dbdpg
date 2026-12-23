#!perl

## Test asynchronous queries

use 5.008001;
use strict;
use warnings;
use lib 'blib/lib', 'blib/arch', 't';
use Test::More;
use Time::HiRes qw/sleep/;
use DBD::Pg ':async';
require 'dbdpg_test_setup.pl';
select(($|=1,select(STDERR),$|=1)[1]);

my $dbh = connect_database({AutoCommit => 1});

if (! $dbh) {
    plan skip_all => 'Connection to database failed, cannot continue testing';
}

## Second handle with errors suppressed for expected-failure tests
my $dbh_noerr = connect_database({AutoCommit => 1});
if (! $dbh_noerr) {
    plan skip_all => 'Second connection to database failed, cannot continue testing';
}
$dbh_noerr->{RaiseError} = 0;
$dbh_noerr->{PrintError} = 0;

plan tests => 197;

isnt ($dbh, undef, 'Connect to database for async testing');

my ($t,$sth,$res);
my $pgversion = $dbh->{pg_server_version};

## First, test out do() in all its variants

$t=q{Method do() works as expected with no args};
eval {
    $res = $dbh->do('SELECT 123');
};
is ($@, q{}, $t);
is ($res, 1, $t);

$t=q{Method do() works as expected with an unused attribute};
eval {
    $res = $dbh->do('SELECT 123', {pg_nosuch => 'arg'});
};
is ($@, q{}, $t);
is ($res, 1, $t);

$t=q{Method do() works as expected with an unused attribute and a non-prepared param};
eval {
    $res = $dbh->do('SET random_page_cost TO ?', undef, '2.2');
};
is ($@, q{}, $t);
is ($res, '0E0', $t);

$t=q{Method do() works as expected with an unused attribute and multiple real bind params};
eval {
    $res = $dbh->do('SELECT count(*) FROM pg_class WHERE reltuples IN (?,?,?)', undef, 1,2,3);
};
is ($@, q{}, $t);
is ($res, 1, $t);

$t=q{Canceling a non-async do() query gives an error};
eval {
    $res = $dbh->pg_cancel();
};
like ($@, qr{No asynchronous query is running}, $t);

$t=q{Method do() works as expected with an asynchronous flag};
eval {
    $res = $dbh->do('SELECT 123', {pg_async => PG_ASYNC});
};
is ($@, q{}, $t);
is ($res, '0E0', $t);

$t=q{Database attribute "async_status" returns 1 after async query};
$res = $dbh->{pg_async_status};
is ($res, +1, $t);

sleep 1;
$t=q{Canceling an async do() query works};
eval {
    $res = $dbh->pg_cancel();
};
is ($@, q{}, $t);

$t=q{Database method pg_cancel returns a false value when cancellation works but finished};
is ($res, q{}, $t);

$t=q{Database attribute "async_status" returns 0 after pg_cancel};
$res = $dbh->{pg_async_status};
is ($res, 0, $t);

$t=q{Running do() after a canceled query works};
eval {
    $res = $dbh->do('SELECT 123');
};
is ($@, q{}, $t);

$t=q{Database attribute "async_status" returns 0 after normal query run};
$res = $dbh->{pg_async_status};
is ($res, 0, $t);

$t=q{Method pg_ready() fails after a non-async query};
eval {
    $dbh->pg_ready();
};
like ($@, qr{No async}, $t);

$res = $dbh->do('SELECT 123', {pg_async => PG_ASYNC});
$t=q{Method pg_ready() works after async query};
## Sleep a sub-second to make sure the server has caught up
sleep 0.2;
eval {
    $res = $dbh->pg_ready();
};
is ($@, q{}, $t);

$t=q{Database method pg_ready() returns 1 after a completed async do()};
is ($res, 1, $t);

$res = $dbh->pg_ready();
$t=q{Database method pg_ready() returns true when called a second time};
is ($res, 1, $t);
$res = $dbh->pg_cancel();

$t=q{Database method pg_cancel() returns expected false value for completed value};
is ($res, q{}, $t);

$t=q{Method do() runs after pg_cancel has cleared the async query};
eval {
    $dbh->do('SELECT 456');
};
is ($@, q{}, $t);

$dbh->do(q{SELECT 'async2'}, {pg_async => PG_ASYNC});

$t=q{Method do() fails when async query has not been cleared};
eval {
    $dbh->do(q{SELECT 'async_blocks'});
};
like ($@, qr{previous async}, $t);

$t=q{Database method pg_result works as expected};
eval {
    $res = $dbh->pg_result();
};
is ($@, q{}, $t);

$t=q{Database method pg_result() returns correct value};
is ($res, 1, $t);

$t=q{Database method pg_result() fails when called twice};
eval {
    $dbh->pg_result();
};
like ($@, qr{No async}, $t);

$t=q{Database method pg_cancel() fails when called after pg_result()};
eval {
    $dbh->pg_cancel();
};
like ($@, qr{No async}, $t);

$t=q{Database method pg_ready() fails when called after pg_result()};
eval {
    $dbh->pg_ready();
};
like ($@, qr{No async}, $t);

$t=q{Database method do() works after pg_result()};
eval {
    $dbh->do('SELECT 123');
};
is ($@, q{}, $t);

SKIP: {

    if ($pgversion < 80200) {
        skip ('Need pg_sleep() to perform rest of async tests: your Postgres is too old', 17);
    }

    eval {
        $dbh->do('SELECT pg_sleep(0)');
    };
    is ($@, q{}, 'Calling pg_sleep works as expected');

    my $time = time();
    eval {
        $res = $dbh->do('SELECT pg_sleep(2)', {pg_async => PG_ASYNC});
    };
    $time = time()-$time;
    $t = q{Database method do() returns right away when in async mode};
    cmp_ok ($time, '<=', 1, $t);

    $t=q{Method pg_ready() returns false when query is still running};
    $res = $dbh->pg_ready();
    is ($res, 0, $t);

    pass ('Sleeping to allow query to finish');
    sleep(3);
    $t=q{Method pg_ready() returns true when query is finished};
    $res = $dbh->pg_ready();
    ok ($res, $t);

    $t=q{Method do() will not work if async query not yet cleared};
    eval {
        $dbh->do('SELECT pg_sleep(2)', {pg_async => PG_ASYNC});
    };
    like ($@, qr{previous async}, $t);

    $t=q{Database method pg_cancel() works while async query is running};
    eval {
        $res = $dbh->pg_cancel();
    };
    is ($@, q{}, $t);
    $t=q{Database method pg_cancel returns false when query has already finished};
    ok (!$res, $t);

    $t=q{Database method pg_result() fails after async query has been canceled};
    eval {
        $res = $dbh->pg_result();
    };
    like ($@, qr{No async}, $t);

    $t=q{Database method do() cancels the previous async when requested};
    eval {
        $res = $dbh->do('SELECT pg_sleep(2)', {pg_async => PG_ASYNC + PG_OLDQUERY_CANCEL});
    };
    is ($@, q{}, $t);

    $t=q{Database method pg_result works when async query is still running};
    eval {
        $res = $dbh->pg_result();
    };
    is ($@, q{}, $t);

    ## Now throw in some execute after the do()
    $sth = $dbh->prepare('SELECT 567');

    $t = q{Running execute after async do() gives an error};
    $dbh->do('SELECT pg_sleep(2)', {pg_async => PG_ASYNC});
    eval {
        $res = $sth->execute();
    };
    like ($@, qr{previous async}, $t);

    $t = q{Running execute after async do() works when told to cancel};
    $sth = $dbh->prepare('SELECT 678', {pg_async => PG_OLDQUERY_CANCEL});
    eval {
        $sth->execute();
    };
    is ($@, q{}, $t);

    $t = q{Running execute after async do() works when told to wait};
    $dbh->do('SELECT pg_sleep(2)', {pg_async => PG_ASYNC});
    $sth = $dbh->prepare('SELECT 678', {pg_async => PG_OLDQUERY_WAIT});
    eval {
        $sth->execute();
    };
    is ($@, q{}, $t);

    $sth->finish();

    $t = q{Can get result of an async query which already finished after pg_send_cancel};
    $dbh->do('select 123', { pg_async => PG_ASYNC});
    sleep(1);
    $dbh->pg_send_cancel();
    $res = $dbh->pg_result();
    is($res, 1, $t);

    $dbh->do('select pg_sleep(10)', { pg_async => PG_ASYNC });
    $dbh->pg_send_cancel();
    $res = $dbh->pg_result();
    is (0+$res, 0, 'pg_result returns zero after canceled query');
    is ($dbh->state(), '57014', 'state is 57014 after canceled query');
} ## end of pg_sleep skip

$t=q{Method execute() works when prepare has PG_ASYNC flag};
$sth = $dbh->prepare('SELECT 123', {pg_async => PG_ASYNC});
eval {
    $sth->execute();
};
is ($@, q{}, $t);

$t=q{Database attribute "async_status" returns 1 after prepare async};
$res = $dbh->{pg_async_status};
is ($res, 1, $t);

$t=q{Method do() fails when previous async prepare has been executed};
eval {
    $dbh->do('SELECT 123');
};
like ($@, qr{previous async}, $t);

$t=q{Method execute() fails when previous async prepare has been executed};
eval {
    $sth->execute();
};
like ($@, qr{previous async}, $t);

$t=q{Database method pg_cancel works if async query has already finished};
sleep 0.5;
eval {
    $res = $sth->pg_cancel();
};
is ($@, q{}, $t);

$t=q{Statement method pg_cancel() returns a false value when cancellation works but finished};
is ($res, q{}, $t);

$t=q{Method do() fails when previous execute async has not been cleared};
$sth->execute();
$sth->finish(); ## Ideally, this would clear out the async, but it cannot at the moment
eval {
    $dbh->do('SELECT 345');
};
like ($@, qr{previous async}, $t);

$dbh->pg_cancel;

$t=q{Directly after pg_cancel(), pg_async_status is 0};
is ($dbh->{pg_async_status}, 0, $t);
$sth->execute();

$t=q{After async execute, pg_async_status is 1};
is ($dbh->{pg_async_status}, 1, $t);

$t=q{Method pg_result works after a prepare/execute call};
eval {
    $res = $dbh->pg_result;
};
is ($@, q{}, $t);

$t=q{Method pg_result() returns expected result after prepare/execute select};
is ($res, 1, $t);

$t=q{Method fetchall_arrayref works after pg_result};
eval {
    $res = $sth->fetchall_arrayref();
};
is ($@, q{}, $t);

$t=q{Method fetchall_arrayref returns correct result after pg_result};
is_deeply ($res, [[123]], $t);

$dbh->do('CREATE TABLE dbd_pg_test5(id INT, t TEXT)');
$sth->execute();

$t=q{Method prepare() works when passed in PG_OLDQUERY_CANCEL};

my $sth2;
my $SQL = 'INSERT INTO dbd_pg_test5(id) SELECT 123 UNION SELECT 456';
eval {
    $sth2 = $dbh->prepare($SQL, {pg_async => PG_ASYNC + PG_OLDQUERY_CANCEL});
};
is ($@, q{}, $t);

$t=q{Fetch on canceled statement handle fails};
eval {
    $sth->fetch();
};
like ($@, qr{no statement executing}, $t);

$t=q{Method execute works after async + cancel prepare};
eval {
    $sth2->execute();
};
is ($@, q{}, $t);

$t=q{Statement method pg_result works on async statement handle};
eval {
    $res = $sth2->pg_result();
};
is ($@, q{}, $t);

$t=q{Statement method pg_result returns correct result after execute};
is ($res, 2, $t);

$sth2->execute();

$t=q{Database method pg_result works on async statement handle};
eval {
    $res = $sth2->pg_result();
};
is ($@, q{}, $t);
$t=q{Database method pg_result returns correct result after execute};
is ($res, 2, $t);

{
    my ($sth0, $sth1, $old_switch);

    #
    # Test that handle_old_async deals correctly with async prepares.
    # See https://github.com/bucardo/dbdpg/pull/142#issuecomment-4260460925
    #

    $t=q{Pending async prepare handled correctly by handle_old_async};

    # Start an async prepare.
    $sth0 = $dbh->prepare('select * from dbd_pg_test5 where id = ?', { pg_async => PG_ASYNC, pg_prepare_now => 1 });

    # Tell execute that it should prepare on first execution.
    $old_switch = $$dbh{switch_prepared};
    $dbh->{pg_switch_prepared} = 1;

    # Create async statement w/o prepare.
    $sth1 = $dbh->prepare('select * from dbd_pg_test5 where t = ?', { pg_async => PG_ASYNC | PG_OLDQUERY_WAIT});

    # Execute. This will call handle_old_async to wait for the result
    # of the previous async prepare & query and then start a second
    # async prepare.
    $sth1->execute(2);
    eval {
        # Wait for result.
        # Without the fix, this will abort with
        #
        #  prepared statement "dbdpg_p3993_X" already exists
        #
        # as first and second prepare will have used the same
        # prepare_number because handle_old_async didn't increment
        # it.
        $dbh->pg_result();
    };
    is ($@, q{}, $t);

    $dbh->{pg_switch_prepared} = $old_switch;
}

$dbh->do('DROP TABLE dbd_pg_test5');

## TODO: More pg_sleep tests with execute

## ====================================================================
## Regression tests for async query ownership and data preservation
## (GitHub issue #105)
## ====================================================================

my ($sth1, $sth3, $rows, $id, $val, @sths);

## pg_result() on the wrong statement handle returns an error and does not steal results

$sth1 = $dbh->prepare(q{SELECT 991 AS id}, { pg_async => PG_ASYNC });
$sth2 = $dbh->prepare(q{SELECT 992 AS id}, { pg_async => PG_ASYNC });

$t=q{Async execute on sth1 succeeds};
ok ($sth1->execute, $t);

$t=q{pg_result() on wrong statement handle mentions wrong statement};
eval { $rows = $sth2->pg_result; };
like ($@, qr/wrong statement/i, $t);

$t=q{pg_result() on correct statement handle returns expected row count};
$rows = $sth1->pg_result;
is ($rows, 1, $t);

$t=q{fetchrow_array on correct statement handle returns expected data};
($id) = $sth1->fetchrow_array;
is ($id, 991, $t);

$sth1->finish;
$sth2->finish;

## $dbh->pg_result() retrieves results and finished statement cannot steal new async results

$sth1 = $dbh->prepare(q{SELECT 993 AS num}, { pg_async => PG_ASYNC });

$t=q{Async execute on sth1 for dbh->pg_result test};
ok ($sth1->execute, $t);

$t=q{$dbh->pg_result() returns expected row count};
$rows = $dbh->pg_result;
is ($rows, 1, $t);

$t=q{Data is accessible via statement handle after $dbh->pg_result()};
($val) = $sth1->fetchrow_array;
is ($val, 993, $t);

$t=q{$dbh->pg_result() with no pending async query mentions no async};
eval { $dbh->pg_result; };
like ($@, qr/no async/i, $t);

$sth1->finish;

$sth2 = $dbh->prepare(q{SELECT 994}, { pg_async => PG_ASYNC });

$t=q{Async execute on sth2 after sth1 finished};
ok ($sth2->execute, $t);

$t=q{Finished statement handle cannot retrieve results from new async query};
eval { $sth1->pg_result; };
like ($@, qr/no async|wrong statement/i, $t);

$sth2->pg_result;
$sth2->finish;

## Destroying an unrelated statement handle does not cancel an active async query

$sth1 = $dbh->prepare(q{SELECT 991 AS id}, { pg_async => PG_ASYNC });

$t=q{Async execute on sth1 before destroying unrelated statement};
ok ($sth1->execute, $t);

## Scope block: create and destroy an unrelated statement handle
{
    $sth2 = $dbh->prepare(q{SELECT 992 AS id}, { pg_async => PG_ASYNC });
    $t=q{Unrelated statement handle created};
    ok ($sth2, $t);
}
$t=q{Unrelated statement handle destroyed via scope exit};
pass ($t);

$t=q{pg_result() returns expected row count after unrelated destroy};
$rows = $sth1->pg_result;
is ($rows, 1, $t);

$t=q{fetchrow_array returns expected data after unrelated destroy};
($id) = $sth1->fetchrow_array;
is ($id, 991, $t);

$t=q{Statement finish succeeds after unrelated destroy};
ok ($sth1->finish, $t);

## Only the statement that initiated the async query can retrieve its result

for my $i (1..3) {
    my $qval = 990 + $i;
    $sths[$i] = $dbh->prepare(qq{SELECT $qval AS id}, { pg_async => PG_ASYNC });
    $t=qq{Statement $i prepared for cross-statement test};
    ok ($sths[$i], $t);
}

$t=q{Async execute on middle statement only};
ok ($sths[2]->execute, $t);

$t=q{Non-executing statement gets appropriate error};
eval { $sths[1]->pg_result; };
like ($@, qr/no async|wrong statement/i, $t);

$t=q{Other non-executing statement gets appropriate error};
eval { $sths[3]->pg_result; };
like ($@, qr/no async|wrong statement/i, $t);

$t=q{Executing statement retrieves its own async result};
ok ($sths[2]->pg_result, $t);

$t=q{Executing statement gets correct data};
($id) = $sths[2]->fetchrow_array;
is ($id, 992, $t);

$_->finish for grep { defined } @sths;

## PG_OLDQUERY_WAIT auto-retrieves results for the owning statement

$sth1 = $dbh->prepare(q{SELECT 991 AS id, pg_sleep(0.001)}, { pg_async => PG_ASYNC });

$t=q{Async execute on sth1 for OLDQUERY_WAIT auto-retrieve test};
ok ($sth1->execute, $t);

$sth2 = $dbh->prepare(q{SELECT 992 AS id}, { pg_async => PG_ASYNC + PG_OLDQUERY_WAIT });

$t=q{Async execute with OLDQUERY_WAIT on sth2 waits for sth1};
ok ($sth2->execute, $t);

$sth3 = $dbh->prepare(q{SELECT 993 AS id}, { pg_async => PG_ASYNC + PG_OLDQUERY_WAIT });

$t=q{Async execute with OLDQUERY_WAIT on sth3 waits for sth2};
ok ($sth3->execute, $t);

$t=q{pg_result() on sth3 succeeds};
ok ($sth3->pg_result, $t);

$t=q{pg_result() on sth1 retrieves auto-stored results};
ok ($sth1->pg_result, $t);

$t=q{pg_result() on sth2 retrieves auto-stored results};
ok ($sth2->pg_result, $t);

$t=q{sth1 has correct auto-retrieved data};
($val) = $sth1->fetchrow_array;
is ($val, 991, $t);

$t=q{sth2 has correct data};
($val) = $sth2->fetchrow_array;
is ($val, 992, $t);

$t=q{sth3 has correct data};
($val) = $sth3->fetchrow_array;
is ($val, 993, $t);

$sth1->finish;
$sth2->finish;
$sth3->finish;

## Errors from PG_OLDQUERY_WAIT are attributed to the correct statement
## Use the no-error handle since pg_result on error results raises

$sth1 = $dbh_noerr->prepare(q{SELECT * FROM dbd_pg_missing1}, { pg_async => PG_ASYNC });

$t=q{Async execute on query referencing dbd_pg_missing1};
ok ($sth1->execute, $t);

$sth2 = $dbh_noerr->prepare(q{SELECT * FROM dbd_pg_missing2}, { pg_async => PG_ASYNC + PG_OLDQUERY_WAIT });

$t=q{Async execute with OLDQUERY_WAIT on query referencing dbd_pg_missing2};
ok ($sth2->execute, $t);

my $good = $dbh_noerr->prepare(q{SELECT 994}, { pg_async => PG_ASYNC + PG_OLDQUERY_WAIT });

$t=q{Async execute with OLDQUERY_WAIT on valid query};
ok ($good->execute, $t);

$t=q{pg_result() on query with dbd_pg_missing1 fails};
ok (!$sth1->pg_result, $t);

$t=q{Error for dbd_pg_missing1 query mentions the correct table name};
like ($sth1->errstr || '', qr/dbd_pg_missing1/, $t);

$t=q{pg_result() on query with dbd_pg_missing2 fails};
ok (!$sth2->pg_result, $t);

$t=q{Error for dbd_pg_missing2 query mentions the correct table name};
like ($sth2->errstr || '', qr/dbd_pg_missing2/, $t);

$t=q{pg_result() on valid query after error queries succeeds};
ok ($good->pg_result, $t);

$sth1->finish;
$sth2->finish;
$good->finish;

## PG_OLDQUERY_WAIT preserves data from the previous async query via auto-retrieve

$sth1 = $dbh->prepare(q{SELECT 991 AS id}, { pg_async => PG_ASYNC });

$t=q{Async execute on sth1 for data preservation test};
ok ($sth1->execute, $t);

$sth2 = $dbh->prepare(q{SELECT 992 AS id}, { pg_async => PG_ASYNC + PG_OLDQUERY_WAIT });

$t=q{Async execute with OLDQUERY_WAIT triggers auto-retrieve of sth1 results};
ok ($sth2->execute, $t);

$t=q{Auto-retrieved data from sth1 is preserved and correct};
($val) = $sth1->fetchrow_array;
is ($val, 991, $t);

$t=q{pg_result() on sth2 after OLDQUERY_WAIT succeeds};
ok ($sth2->pg_result, $t);

$t=q{sth2 data is correct after OLDQUERY_WAIT};
($val) = $sth2->fetchrow_array;
is ($val, 992, $t);

$t=q{sth2 finish succeeds};
ok ($sth2->finish, $t);

$sth1->finish;

## pg_result() without pg_ready() must still send the query after an async prepare (GH #217)

$dbh->do(q{CREATE TABLE dbd_pg_async217 (id INT PRIMARY KEY, t TEXT)});
my $async217_ids = sub {
    my $ids = $dbh->selectcol_arrayref(q{SELECT id FROM dbd_pg_async217 ORDER BY id});
    $dbh->do(q{DELETE FROM dbd_pg_async217});
    return $ids;
};
my $insert217 = q{INSERT INTO dbd_pg_async217 VALUES (?)};

$t=q{One async server-prepared sth executed 4 times with pg_result() between executes inserts every row};
eval {
    $sth1 = $dbh->prepare($insert217, { pg_async => PG_ASYNC, pg_server_prepare => 1 });
    for my $id (1..4) {
        $dbh->pg_result if $id > 1;
        $sth1->execute($id);
    }
    $res = $dbh->pg_result;
};
is ($@, q{}, $t);
is ($res, 1, "$t - final pg_result() returns rows affected by the INSERT");
is_deeply ($async217_ids->(), [1..4], "$t - all rows present");

$t=q{Sync sth followed by async sth: pg_result() after async prepare still runs the query};
eval {
    $sth1 = $dbh->prepare($insert217);
    $sth1->execute($_) for 1, 2;
    $sth2 = $dbh->prepare($insert217, { pg_async => PG_ASYNC });
    for my $id (3, 4) {
        $sth2->execute($id);
        $res = $sth2->pg_result;
        die "Wrong row count ($res) for id $id\n" if $res != 1;
    }
};
is ($@, q{}, $t);
is_deeply ($async217_ids->(), [1..4], "$t - all rows present");

$t=q{Two async statement handles executed alternately do not collide on prepared statement names};
eval {
    my @alt_sths = map { $dbh->prepare($insert217, { pg_async => PG_ASYNC }) } 1, 2;
    for my $id (1..4) {
        $dbh->pg_result if $id > 1;
        $alt_sths[$id % 2]->execute($id);
    }
    $dbh->pg_result;
};
is ($@, q{}, $t);
is_deeply ($async217_ids->(), [1..4], "$t - all rows present");

$t=q{pg_result() reports an error from a failed async prepare};
$sth1 = $dbh_noerr->prepare(q{INSERT INTO dbd_pg_async217_missing VALUES (?)}, { pg_async => PG_ASYNC });
for my $id (1, 2) { ## First execute uses an unnamed statement, second does the prepare
    $dbh_noerr->pg_result if $id > 1;
    $sth1->execute($id);
}
$res = $dbh_noerr->pg_result;
is ($res, undef, $t);
like ($dbh_noerr->errstr, qr{dbd_pg_async217_missing}, "$t - error message mentions the missing table");

$t=q{Database handle is usable after a failed async prepare};
is ($dbh_noerr->{pg_async_status}, 0, $t);
eval { $dbh_noerr->do('SELECT 1') or die $dbh_noerr->errstr };
is ($@, q{}, "$t - synchronous query works");

## An async prepare that no execute() is waiting on must never run the query

$t=q{pg_prepare_now: pg_result() before execute() runs nothing};
$sth1 = $dbh->prepare($insert217, { pg_async => PG_ASYNC, pg_prepare_now => 1 });
$res = $dbh->pg_result;
is ($res, '0E0', $t);
is_deeply ($async217_ids->(), [], "$t - no row inserted");

$t=q{pg_prepare_now: execute() after pg_result() uses the prepared statement};
$sth1->execute(1);
$res = $dbh->pg_result;
is ($res, 1, $t);
is_deeply ($async217_ids->(), [1], "$t - row inserted");

$t=q{pg_prepare_now: pg_ready() before execute() runs nothing};
$sth1 = $dbh->prepare($insert217, { pg_async => PG_ASYNC, pg_prepare_now => 1 });
$res = 0;
for (1..500) { last if $res = $dbh->pg_ready; sleep 0.01; }
is ($res, 1, $t);
is ($dbh->pg_result, '0E0', "$t - pg_result() then returns 0E0");
is_deeply ($async217_ids->(), [], "$t - no row inserted");

$t=q{pg_prepare_now: PG_OLDQUERY_WAIT from another handle runs nothing};
$sth1 = $dbh->prepare($insert217, { pg_async => PG_ASYNC, pg_prepare_now => 1 });
$sth2 = $dbh->prepare(q{SELECT 1}, { pg_async => PG_ASYNC + PG_OLDQUERY_WAIT });
$sth2->execute;
is ($sth2->pg_result, 1, $t);
is_deeply ($async217_ids->(), [], "$t - no row inserted");
$sth1->execute(2);
is ($dbh->pg_result, 1, "$t - later execute() works");
is_deeply ($async217_ids->(), [2], "$t - later execute() inserts its row");

$t=q{pg_prepare_now: destroying the handle before execute() runs nothing};
undef $sth1;
$sth1 = $dbh->prepare($insert217, { pg_async => PG_ASYNC, pg_prepare_now => 1 });
undef $sth1;
is_deeply ($async217_ids->(), [], $t);

$t=q{pg_prepare_now: PG_OLDQUERY_CANCEL from another handle does not reuse the statement name};
$sth1 = $dbh->prepare($insert217, { pg_async => PG_ASYNC, pg_prepare_now => 1 });
$sth2 = $dbh->prepare(q{SELECT 1}, { pg_async => PG_ASYNC + PG_OLDQUERY_CANCEL });
eval {
    $sth2->execute;
    $sth2->pg_result;
    $sth3 = $dbh->prepare($insert217, { pg_prepare_now => 1 });
    $sth3->execute(3);
};
is ($@, q{}, $t);
is_deeply ($async217_ids->(), [3], "$t - only the later row inserted");
undef $sth3;

$t=q{pg_prepare_now without placeholders: execute() waits for the prepare};
$sth1 = $dbh->prepare(q{INSERT INTO dbd_pg_async217 VALUES (4)}, { pg_async => PG_ASYNC, pg_prepare_now => 1 });
eval { $sth1->execute; };
is ($@, q{}, $t);
is ($dbh->pg_result, 1, "$t - pg_result() returns rows affected");
is_deeply ($async217_ids->(), [4], "$t - row inserted");

$t=q{pg_prepare_now with AutoCommit off: a failed prepare is reported by execute()};
$dbh_noerr->{AutoCommit} = 0;
$sth1 = $dbh_noerr->prepare(q{INSERT INTO dbd_pg_async217_missing VALUES (?)}, { pg_async => PG_ASYNC, pg_prepare_now => 1 });
$res = $sth1->execute(1);
is ($res, undef, $t);
like ($dbh_noerr->errstr, qr{dbd_pg_async217_missing}, "$t - error message mentions the missing table");
is ($dbh_noerr->{pg_async_status}, 0, "$t - no async query left running");
$dbh_noerr->rollback;
$dbh_noerr->{AutoCommit} = 1;

$t=q{pg_prepare_now: failed prepare collected by PG_OLDQUERY_WAIT leaves no statement name behind};
$sth1 = $dbh_noerr->prepare(q{INSERT INTO dbd_pg_async217_missing VALUES (?)}, { pg_async => PG_ASYNC, pg_prepare_now => 1 });
$sth2 = $dbh_noerr->prepare(q{SELECT 1}, { pg_async => PG_ASYNC + PG_OLDQUERY_WAIT });
$sth2->execute;
$sth2->pg_result;
is ($sth1->{pg_prepare_name}, undef, $t);
undef $sth1;

$t=q{Failed async prepare collected by PG_OLDQUERY_WAIT does not leave last_result pointing at a freed result};
$dbh_noerr->do(q{CREATE TABLE dbd_pg_async217_drop (id INT)});
$sth1 = $dbh_noerr->prepare(q{INSERT INTO dbd_pg_async217_drop VALUES (?)}, { pg_async => PG_ASYNC });
$sth1->{pg_switch_prepared} = 2; ## Unprepared first execute, async prepare on the second
$sth1->execute(1);
$dbh_noerr->pg_result; ## last_result is now the result of $sth1
$dbh->do(q{DROP TABLE dbd_pg_async217_drop});
$sth1->execute(2);
$sth2 = $dbh_noerr->prepare(q{SELECT 1}, { pg_async => PG_ASYNC + PG_OLDQUERY_WAIT });
$sth2->execute;
$sth2->pg_result;
is ($dbh_noerr->pg_error_field('sqlstate'), undef, $t);
is ($sth1->pg_result, undef, "$t - pg_result() on the statement reports the failure");
like ($sth1->errstr, qr{dbd_pg_async217_drop}, "$t - error message mentions the dropped table");
undef $sth1;

## An execute() still waiting on its async prepare is an old async query

{
    my $old_switch = $dbh->{pg_switch_prepared};
    $dbh->{pg_switch_prepared} = 1; ## Prepare on the first execute

    $t=q{Second execute() while the first waits on its async prepare fails without PG_OLDQUERY_*};
    $sth1 = $dbh_noerr->prepare($insert217, { pg_async => PG_ASYNC });
    $sth1->{pg_switch_prepared} = 1;
    $sth1->execute(1);
    $res = $sth1->execute(2);
    is ($res, undef, $t);
    like ($dbh_noerr->errstr, qr{previous async}, "$t - error message");
    is ($dbh_noerr->pg_result, 1, "$t - first execute still collected");
    is_deeply ($async217_ids->(), [1], "$t - only first row inserted");

    $t=q{Second execute() while the first waits on its async prepare, with PG_OLDQUERY_WAIT};
    $sth1 = $dbh->prepare($insert217, { pg_async => PG_ASYNC + PG_OLDQUERY_WAIT });
    eval {
        $sth1->execute(1);
        $sth1->execute(2);
        $sth1->pg_result;
    };
    is ($@, q{}, $t);
    is_deeply ($async217_ids->(), [1,2], "$t - both rows inserted");

    $t=q{Second execute() while the first waits on its async prepare, with PG_OLDQUERY_CANCEL};
    $sth1 = $dbh->prepare($insert217, { pg_async => PG_ASYNC + PG_OLDQUERY_CANCEL });
    eval {
        $sth1->execute(1);
        $sth1->execute(2);
        $sth1->pg_result;
    };
    is ($@, q{}, $t);
    is_deeply ($async217_ids->(), [2], "$t - only the second row inserted");

    $t=q{Values bound again before pg_result() do not change a query waiting on its async prepare};
    $sth1 = $dbh->prepare(q{INSERT INTO dbd_pg_async217 (id, t) VALUES (?, ?)}, { pg_async => PG_ASYNC });
    $sth1->bind_param(1, 5);
    $sth1->bind_param(2, 'short');
    $sth1->execute;
    $sth1->bind_param(1, 6);
    $sth1->bind_param(2, 'x' x 100_000);
    $dbh->pg_result;
    is_deeply ($dbh->selectall_arrayref(q{SELECT id, t FROM dbd_pg_async217}), [[5, 'short']], $t);
    $async217_ids->();

    $t=q{pg_cancel() stops a query waiting on its async prepare};
    $sth1 = $dbh->prepare($insert217, { pg_async => PG_ASYNC });
    $sth1->execute(7);
    $res = $sth1->pg_cancel;
    ok ($res, $t);
    is_deeply ($async217_ids->(), [], "$t - no row inserted");

    $t=q{Bytea values bound again before pg_result() do not change a query waiting on its async prepare};
    $sth1 = $dbh->prepare(q{INSERT INTO dbd_pg_async217 (id, t) VALUES (?, encode(?, 'hex'))}, { pg_async => PG_ASYNC });
    $sth1->bind_param(1, 8);
    $sth1->bind_param(2, "a\0b\0c", { pg_type => DBD::Pg::PG_BYTEA });
    $sth1->execute;
    $sth1->bind_param(2, 'z' x 1000, { pg_type => DBD::Pg::PG_BYTEA });
    $dbh->pg_result;
    is_deeply ($dbh->selectall_arrayref(q{SELECT id, t FROM dbd_pg_async217}), [[8, '6100620063']], $t);
    $async217_ids->();

    $t=q{pg_cancel() returns false when the prepare of the waiting query failed};
    $sth1 = $dbh_noerr->prepare(q{INSERT INTO dbd_pg_async217_missing VALUES (?)}, { pg_async => PG_ASYNC });
    $sth1->{pg_switch_prepared} = 1;
    $sth1->execute(1);
    ok (! $sth1->pg_cancel, $t);
    is ($dbh_noerr->{pg_async_status}, 0, "$t - no async query left running");

    $t=q{pg_prepare_now while a query waits on its async prepare fails without PG_OLDQUERY_*};
    $sth1 = $dbh_noerr->prepare($insert217, { pg_async => PG_ASYNC });
    $sth1->{pg_switch_prepared} = 1;
    $sth1->execute(9);
    $sth2 = $dbh_noerr->prepare(q{SELECT 1 WHERE 1 = ?}, { pg_prepare_now => 1 });
    is ($sth2, undef, $t);
    like ($dbh_noerr->errstr, qr{previous async}, "$t - error message");
    is ($dbh_noerr->pg_result, 1, "$t - waiting query still runs");
    is_deeply ($async217_ids->(), [9], "$t - row inserted");

    $t=q{PG_OLDQUERY_CANCEL with AutoCommit off after a failed async prepare leaves a usable transaction};
    $dbh_noerr->{AutoCommit} = 0;
    $sth1 = $dbh_noerr->prepare(q{INSERT INTO dbd_pg_async217_missing VALUES (?)}, { pg_async => PG_ASYNC });
    $sth1->{pg_switch_prepared} = 1;
    $sth1->execute(1);
    $sth2 = $dbh_noerr->prepare(q{SELECT 1}, { pg_async => PG_ASYNC + PG_OLDQUERY_CANCEL });
    $sth2->execute;
    is ($sth2->pg_result, 1, $t);
    $dbh_noerr->rollback;
    $dbh_noerr->{AutoCommit} = 1;

    $t=q{PG_OLDQUERY_CANCEL cancels an async prepare that is blocked};
    $dbh_noerr->begin_work;
    $dbh_noerr->do(q{LOCK TABLE dbd_pg_async217 IN ACCESS EXCLUSIVE MODE});
    $sth1 = $dbh->prepare($insert217, { pg_async => PG_ASYNC });
    $sth1->execute(10); ## The prepare waits for the lock
    sleep 0.2;
    $sth2 = $dbh->prepare(q{SELECT 1}, { pg_async => PG_ASYNC + PG_OLDQUERY_CANCEL });
    my $cancel_start = time;
    $SIG{ALRM} = sub { $dbh_noerr->rollback; };
    alarm 10; ## Release the lock eventually, should the cancel not work
    eval {
        $sth2->execute;
        $sth2->pg_result;
    };
    alarm 0;
    is ($@, q{}, $t);
    cmp_ok (time - $cancel_start, '<', 5, "$t - without waiting for the lock");
    $dbh_noerr->rollback if ! $dbh_noerr->{AutoCommit};
    is ($sth1->{pg_prepare_name}, undef, "$t - cancelled prepare leaves no statement name");
    is_deeply ($async217_ids->(), [], "$t - no row inserted");

    $t=q{Destroying a statement handle after disconnect, while its query waits on its async prepare, gives no warnings};
    {
        my $dbh2 = $dbh->clone({ RaiseError => 0, PrintError => 0 });
        my $sth4 = $dbh2->prepare($insert217, { pg_async => PG_ASYNC });
        $sth4->{pg_switch_prepared} = 1;
        $sth4->execute(11);
        $dbh2->disconnect;
        my @warnings;
        local $SIG{__WARN__} = sub { push @warnings, @_ };
        $sth4->{PrintError} = 1;
        undef $sth4;
        is_deeply (\@warnings, [], $t);
    }

    $dbh->{pg_switch_prepared} = $old_switch;
}

## Results auto-retrieved by PG_OLDQUERY_WAIT must not linger after a new execute

$t=q{Statement executed again after its results were auto-retrieved gets its new results};
$sth1 = $dbh->prepare(q{SELECT 1}, { pg_async => PG_ASYNC + PG_OLDQUERY_WAIT });
$sth2 = $dbh->prepare(q{SELECT 2}, { pg_async => PG_ASYNC + PG_OLDQUERY_WAIT });
eval {
    $sth1->execute;
    $sth2->execute; ## Auto-retrieves for sth1
    $sth1->execute; ## Auto-retrieves for sth2
    $sth1->pg_result;
    $sth2->pg_result;
};
is ($@, q{}, $t);
is ($dbh->{pg_async_status}, 0, "$t - no async query left running");
eval { $dbh->do('SELECT 3'); };
is ($@, q{}, "$t - database handle is usable");
$sth1->finish;
$sth2->finish;

$dbh->do(q{DROP TABLE dbd_pg_async217});

# Test async COPY TO STDOUT: non-blocking do(), polling, result, and data drain
$t = q{do() with PG_ASYNC on COPY TO STDOUT returns '0E0' immediately (non-blocking)};
eval {
    $res = $dbh->do(
        q{COPY (SELECT * FROM unnest(ARRAY[1,2,3,4,5,6,7,8,9,10]::int[]) as dbd_pg_asynccopytest(a)) TO STDOUT},
        { pg_async => PG_ASYNC }
    );
};
is ($@, q{}, $t);
is ($res, '0E0', "$t - result is '0E0' (expected for async COPY TO STDOUT)");

$t = q{Database is in async mode after async COPY do()};
is ($dbh->{pg_async_status}, 1, $t);

$t = q{pg_ready() becomes true within reasonable time for small async COPY TO STDOUT};
my $ready = 0;
for my $i (1..12) {  # up to ~12 seconds max wait
    if ($dbh->pg_ready) {
        $ready = 1;
        last;
    }
    sleep 1;
}
ok ($ready, $t);

$t = q{pg_result() succeeds after async COPY TO STDOUT completes without error};
eval {
    $res = $dbh->pg_result();
};
is ($@, q{}, $t);

$t = q{pg_result() after async COPY TO STDOUT returns -1 (rows unknown during COPY)};
is ($res, -1, $t);

$t = q{We can drain the async COPY TO STDOUT data stream via pg_getcopydata loop};
my @copied_rows;
while (1) {
    my $buf = '';
    my $status = $dbh->pg_getcopydata($buf);
    last if !(defined $status && $status >= 0);
    chomp $buf;
    push @copied_rows, $buf;
}
is (scalar @copied_rows, 10, "$t - received correct number of rows from async COPY TO STDOUT");
is_deeply (\@copied_rows, [qw(1 2 3 4 5 6 7 8 9 10)], "$t - correct row values from async COPY TO STDOUT");

$t = q{Async status cleared after full COPY drain + pg_result};
is ($dbh->{pg_async_status}, 0, $t);

# Cleanup / sanity checks
eval { $dbh->pg_ready(); };
like ($@, qr{No async|async query}, 'pg_ready fails after COPY TO STDOUT completed and cleared');

eval { $dbh->do('SELECT 1'); };
is ($@, q{}, 'Normal synchronous query works after async COPY TO STDOUT finished');

## GitHub issue #227: $dbh->pg_result() must free the PGresult it replaces.
## Count PQclear() calls via the libpq trace flag and compare against the same
## work done via $sth->pg_result(), which should always free the old result.
SKIP: {

    ## Reference: https://metacpan.org/pod/File::Temp
    my ($tracefh, $tracefile) = File::Temp::tempfile('dbdpg_test_XXXXXX', SUFFIX => '.tst', UNLINK => 1);

    my $cycles = 5;
    my $lastrow;

    ## Run one statement handle through some async cycles and return how many times PQclear was called.
    my $count_pqclear = sub {
        my ($asth, $use_dbh) = @_;

        my $one_cycle = sub {
            $asth->execute();
            $use_dbh ? $dbh->pg_result() : $asth->pg_result();
            $lastrow = $asth->fetchall_arrayref()->[0][0];
            $asth->finish();
        };

        ## The first cycle has no earlier result to free, so leave it out of the count.
        $one_cycle->();

        seek $tracefh, 0, 0;
        truncate $tracefh, 0;
        ## Tracing is per handle, and both handles are utilized.
        $_->trace($dbh->parse_trace_flag('pglibpq'), $tracefile) for ($dbh, $asth);
        $one_cycle->() for (1..$cycles);
        $_->trace(0) for ($dbh, $asth);
        seek $tracefh, 0, 0;
        return scalar grep { /^PQclear/ } <$tracefh>;
    };

    my @sth_tests = (
        ['single statement',    'SELECT 2270',                           2270, 1],
        ['multiple statements', 'SELECT 2271; SELECT 2272; SELECT 2273', 2273, 3],
    );
    for my $test (@sth_tests) {
        my ($name, $test_sql, $expected_row, $results_per_cycle) = @$test;

        ## Separate handles, each one only ever uses a single pg_result.
        my $sth_for_sth_result = $dbh->prepare($test_sql, {pg_async => PG_ASYNC});
        my $sth_for_dbh_result = $dbh->prepare($test_sql, {pg_async => PG_ASYNC});

        my $cleared_by_sth_result = $count_pqclear->($sth_for_sth_result, 0);

        $t = qq{Repeated \$sth->pg_result() on the same statement handle frees each old result ($name)};
        is ($cleared_by_sth_result, $cycles * $results_per_cycle, $t);

        my $cleared_by_dbh_result = $count_pqclear->($sth_for_dbh_result, 1);

        $t = qq{Repeated \$dbh->pg_result() on the same statement handle frees each old result ($name)};
        is ($cleared_by_dbh_result, $cycles * $results_per_cycle, $t);

        $t = qq{Repeated \$dbh->pg_result() frees as many results as \$sth->pg_result() ($name)};
        is ($cleared_by_dbh_result, $cleared_by_sth_result, $t);

        $t = qq{Repeated \$dbh->pg_result() on the same statement handle still returns the correct row ($name)};
        is ($lastrow, $expected_row, $t);
    }

    close $tracefh;

} ## end of leaked async results skip

cleanup_database($dbh,'test');
$dbh_noerr->disconnect;
$dbh->disconnect;

