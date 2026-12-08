%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%%  Copyright (c) 2007-2020 VMware, Inc. or its affiliates.  All rights reserved.
%%

-module(plugin_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").
-include_lib("prometheus/include/prometheus_model.hrl").

all() ->
    [
      {group, leveled},
      {group, leveled_projection_v1},
      {group, cluster}
    ].

groups() ->
    [
      {leveled, [], [{group, non_parallel_tests}, {group, fine_stats}, {group, leveled_only}]},
      {leveled_only, [], [reload_strategy_is_recovr,
                          bookie_opts_are_tunable,
                          bookie_log_level_defaults_to_warning,
                          fixed_bookie_opts_cannot_be_overridden,
                          tuned_bookie_starts,
                          journal_compaction_is_scheduled,
                          journal_compaction_interval_seconds_is_refreshed,
                          journal_compaction_on_live_store,
                          disable_cleanup]},
      {leveled_projection_v1, [], [topic_projection_v1_to_v2_migration]},
      {cluster, [], [block_is_per_node,
                     block_every_node_survives_remote_restart]},
      {non_parallel_tests, [], [
                                wrong_exchange_argument_type,
                                exchange_argument_type_not_self,
                                routing_topic,
                                routing_topic_unbind_stops_routing,
                                routing_topic_empty_binding_key_isolated,
                                routing_topic_hash_wildcards,
                                routing_direct,
                                routing_fanout,
                                e2e_nodelay,
                                e2e_delay,
                                delay_order,
                                delayed_messages_count,
                                prometheus_delayed_messages_per_exchange,
                                prometheus_delayed_messages_vhost_filter,
                                counters_removed_on_exchange_delete,
                                counter_survives_restart,
                                node_restart_before_delay_expires,
                                node_restart_after_delay_expires,
                                string_delay_header,
                                block_and_unblock,
                                block_survives_restart,
                                block_survives_server_crash,
                                block_file_is_outside_data_dir,
                                block_file_created_while_node_is_down
                               ]},
     {fine_stats, [], [
                       e2e_nodelay,
                       e2e_delay
                      ]}
    ].

%% -------------------------------------------------------------------
%% Setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:set_config(Config, [
        {rmq_nodename_suffix, ?MODULE}
    ]).

end_per_suite(Config) ->
    Config.

init_per_group(leveled, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
        Config,
        [
            {metadata_store, khepri},
            {rmq_nodename_suffix, rabbit_delayed_message_utils:append_to_atom(?MODULE, "-leveled")},
            {tcp_ports_base, 21100}
        ]
    ),
    run_broker_and_clients(Config1);
init_per_group(leveled_projection_v1, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
        Config,
        [
            {metadata_store, khepri},
            {rmq_nodename_suffix, rabbit_delayed_message_utils:append_to_atom(?MODULE, "-proj-v1")},
            {tcp_ports_base, 21400}
        ]
    ),
    %% Boot with all stable feature flags except
    %% delayed_message_topic_projection_v2, so the node starts on the v1
    %% projection and the test can exercise the migration to v2.
    Config2 = rabbit_ct_helpers:merge_app_env(
                Config1,
                {rabbit,
                 [{forced_feature_flags_on_init,
                   {rel, [], [delayed_message_topic_projection_v2]}}]}),
    run_broker_and_clients(Config2);
init_per_group(cluster, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
        Config,
        [
            {metadata_store, khepri},
            {rmq_nodes_count, 3},
            {rmq_nodes_clustered, true},
            {rmq_nodename_suffix, rabbit_delayed_message_utils:append_to_atom(?MODULE, "-cluster")},
            {tcp_ports_base, 21700}
        ]
    ),
    run_broker_and_clients(Config1);
init_per_group(fine_stats, Config) ->
    CollectStatsOrig = get_collect_stats(Config),
    set_collect_stats(Config, fine),
    refresh_config(Config),
    [{collect_statistics, fine}, {collect_statistics_orig, CollectStatsOrig} | Config];
init_per_group(_, Config) ->
    Config.

end_per_group(leveled, Config) ->
    teardown_broker_and_clients(Config);
end_per_group(leveled_projection_v1, Config) ->
    teardown_broker_and_clients(Config);
end_per_group(cluster, Config) ->
    teardown_broker_and_clients(Config);
end_per_group(fine_stats, Config) ->
    CollectStatsOrig = rabbit_ct_helpers:get_config(Config, collect_statistics_orig),
    set_collect_stats(Config, CollectStatsOrig),
    refresh_config(Config),
    Config;
end_per_group(_, Config) ->
    Config.

run_broker_and_clients(Config) ->
    %% The suite declares transient non-exclusive queues, which are
    %% deprecated and denied by default since RabbitMQ 4.3.
    Config1 = rabbit_ct_helpers:merge_app_env(
                Config,
                {rabbit, [{permit_deprecated_features,
                           #{transient_nonexcl_queues => true}}]}),
    rabbit_ct_helpers:run_setup_steps(Config1,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()).

teardown_broker_and_clients(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    TestCaseName = rabbit_ct_helpers:config_to_testcase_name(Config, Testcase),
    BaseName = re:replace(TestCaseName, "/", "-", [global,{return,list}]),
    Config1 = rabbit_ct_helpers:set_config(Config, {test_resource_name, BaseName}),
    reset_publish_out_stats(Config),
    rabbit_ct_helpers:testcase_started(Config1, Testcase).

end_per_testcase(Testcase, Config)
  when Testcase =:= delayed_messages_count;
       Testcase =:= block_and_unblock;
       Testcase =:= block_survives_restart;
       Testcase =:= block_survives_server_crash;
       Testcase =:= block_file_is_outside_data_dir;
       Testcase =:= block_file_created_while_node_is_down;
       Testcase =:= block_is_per_node;
       Testcase =:= block_every_node_survives_remote_restart ->
    %% Never leave routing blocked behind for the next test cases.
    NodeCount = length(rabbit_ct_broker_helpers:get_node_configs(Config,
                                                                 nodename)),
    _ = [catch unblock(Config, Node) || Node <- lists:seq(0, NodeCount - 1)],
    rabbit_ct_helpers:testcase_finished(Config, Testcase);
end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Testcases
%% -------------------------------------------------------------------

wrong_exchange_argument_type(Config) ->
    Chan =  rabbit_ct_client_helpers:open_channel(Config),
    Ex = make_exchange_name(Config, "fail"),
    Type = <<"x-not-valid-type">>,
    process_flag(trap_exit, true),
    ?assertExit(_, amqp_channel:call(Chan, make_exchange(Ex, Type))),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

exchange_argument_type_not_self(Config) ->
    Chan =  rabbit_ct_client_helpers:open_channel(Config),
    Ex = make_exchange_name(Config, "1"),
    Type = <<"x-delayed-message">>,
    process_flag(trap_exit, true),
    ?assertExit(_, amqp_channel:call(Chan, make_exchange(Ex, Type))),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

routing_topic(Config) ->
    BKs = [<<"a.b.c">>, <<"a.*.c">>, <<"a.#">>],
    RKs = [<<"a.b.c">>, <<"a.z.c">>, <<"a.j.k">>, <<"b.b.c">>],
    %% all except <<"b.b.c">> should be routed.
    Count = 3,
    routing_test0(Config, BKs, RKs, <<"topic">>, Count).

%% Journal compaction can only drop superseded objects and tombstones
%% under the `recovr' reload strategy; leveled tests what that strategy
%% then does, this only pins down that the store asks for it.
reload_strategy_is_recovr(Config) ->
    Opts = rabbit_ct_broker_helpers:rpc(
             Config, 0, rabbit_delayed_message_leveled, start_opts,
             ["/tmp/unused"]),
    ?assertEqual([{delayed_msg, recovr}],
                 proplists:get_value(reload_strategy, Opts)),
    ok.

%% The compaction tunables reach the bookie as they are set. Their values
%% are the schema's business, not this module's.
bookie_opts_are_tunable(Config) ->
    Opts = with_bookie_opts(
             Config,
             [{max_run_length, 4},
              {journalcompaction_scoreonein, 4},
              {max_journalobjectcount, 50_000},
              {max_journalsize, 536_870_912},
              {waste_retention_period, 3600},
              {singlefile_compactionpercentage, 40.0},
              {maxrunlength_compactionpercentage, 80.0},
              {leveled_log_level, info}]),
    ?assertEqual(4, proplists:get_value(max_run_length, Opts)),
    ?assertEqual(4, proplists:get_value(journalcompaction_scoreonein, Opts)),
    ?assertEqual(50_000, proplists:get_value(max_journalobjectcount, Opts)),
    ?assertEqual(536_870_912, proplists:get_value(max_journalsize, Opts)),
    ?assertEqual(3600, proplists:get_value(waste_retention_period, Opts)),
    ?assertEqual(40.0,
                 proplists:get_value(singlefile_compactionpercentage, Opts)),
    ?assertEqual(80.0,
                 proplists:get_value(maxrunlength_compactionpercentage, Opts)),
    ?assertEqual(info, proplists:get_value(log_level, Opts)),
    ok.

bookie_log_level_defaults_to_warning(Config) ->
    ?assertEqual(warning,
                 proplists:get_value(log_level, with_bookie_opts(Config, []))),
    Bookie = rabbit_ct_broker_helpers:rpc(
               Config, 0, persistent_term, get,
               [{rabbit_delayed_message_leveled, bookie}]),
    ?assertMatch({warning, _}, rabbit_ct_broker_helpers:rpc(
                                 Config, 0, leveled_bookie, book_logsettings,
                                 [Bookie])),
    ok.

%% The options the store depends on are not tunable, whatever the
%% application environment says.
fixed_bookie_opts_cannot_be_overridden(Config) ->
    Opts = with_bookie_opts(Config,
                            [{reload_strategy, [{delayed_msg, retain}]},
                             {compression_method, lz4},
                             {root_path, "/tmp/somewhere_else"}]),
    ?assertEqual([{delayed_msg, recovr}],
                 proplists:get_value(reload_strategy, Opts)),
    ?assertEqual(none, proplists:get_value(compression_method, Opts)),
    ?assertEqual("/tmp/unused", proplists:get_value(root_path, Opts)),
    ok.

%% A bookie tuned the way the schema allows starts and compacts, down to
%% the smallest journal roll point leveled accepts.
tuned_bookie_starts(Config) ->
    Tunables = [{max_journalobjectcount, 5},
                {journalcompaction_scoreonein, 2},
                {singlefile_compactionpercentage, 40.0},
                {maxrunlength_compactionpercentage, 80.0}],
    ok = rabbit_ct_broker_helpers:disable_plugin(
           Config, 0, rabbitmq_delayed_message_exchange),
    [ok = rabbit_ct_broker_helpers:rpc(
            Config, 0, application, set_env,
            [rabbitmq_delayed_message_exchange, Key, Value])
     || {Key, Value} <- Tunables],
    try
        ok = rabbit_ct_broker_helpers:enable_plugin(
               Config, 0, rabbitmq_delayed_message_exchange),
        Chan = rabbit_ct_client_helpers:open_channel(Config),
        Ex = make_exchange_name(Config, "1"),
        Q = make_queue_name(Config, "1"),
        setup_fabric(Chan, make_exchange(Ex, <<"topic">>), make_queue(Q),
                     <<"a.*.c">>),
        amqp_channel:call(Chan, #'confirm.select'{}),
        publish_messages(Chan, Ex, <<"a.b.c">>, [60000]),
        amqp_channel:wait_for_confirms_or_die(Chan),
        ?assertEqual(ok, rabbit_ct_broker_helpers:rpc(
                           Config, 0, rabbit_delayed_message,
                           compact_journal, [])),
        amqp_channel:call(Chan, #'exchange.delete'{exchange = Ex}),
        amqp_channel:call(Chan, #'queue.delete'{queue = Q}),
        rabbit_ct_client_helpers:close_channel(Chan)
    after
        [ok = rabbit_ct_broker_helpers:rpc(
                Config, 0, application, unset_env,
                [rabbitmq_delayed_message_exchange, Key])
         || {Key, _Value} <- Tunables],
        %% Leave the following cases a store started with the defaults.
        ok = rabbit_ct_broker_helpers:disable_plugin(
               Config, 0, rabbitmq_delayed_message_exchange),
        ok = rabbit_ct_broker_helpers:enable_plugin(
               Config, 0, rabbitmq_delayed_message_exchange)
    end,
    ok.

%% Leveled never schedules journal compaction itself, so the plugin's
%% gen_server has to keep asking for it.
journal_compaction_is_scheduled(Config) ->
    ?assert(compaction_timer_remaining(Config) =< 600_000),
    ok.

%% A changed interval has to be picked up without a node restart, and
%% zero has to disable the periodic runs and then re-arm them.
journal_compaction_interval_seconds_is_refreshed(Config) ->
    try
        set_compaction_interval_seconds(Config, 60),
        ?assert(compaction_timer_remaining(Config) =< 60_000),
        set_compaction_interval_seconds(Config, 0),
        ?assertEqual(undefined, compaction_timer(Config))
    after
        unset_compaction_interval_seconds(Config)
    end,
    ?assert(compaction_timer_remaining(Config) > 60_000),
    ok.

%% A run has to reach the live store, whatever it then finds to reclaim.
journal_compaction_on_live_store(Config) ->
    ?assertEqual(ok, rabbit_ct_broker_helpers:rpc(
                       Config, 0, rabbit_delayed_message,
                       compact_journal, [])),
    ok.

%% Regression: disabling the plugin must run the cleanup boot steps.
%% Two pieces of state need to be released:
%%   * the Khepri topic trie projection and its ETS tables
%%     (rabbit_delayed_message_topic_trie_v2 and
%%     rabbit_delayed_message_topic_binding_v2)
%%   * the Leveled delayed-message store (its in-memory key index ETS
%%     table and the on-disk bookie directory)
%% Re-enabling must restore both.
disable_cleanup(Config) ->
    %% CT nodes boot with all stable feature flags enabled, so the
    %% delayed_message_topic_projection_v2 tables are the ones in use.
    TrieTabs = [rabbit_delayed_message_topic_trie_v2,
                rabbit_delayed_message_topic_binding_v2],
    LeveledIndex = rabbit_delayed_message_leveled_key_index,
    EtsWhereis = fun(T) ->
        rabbit_ct_broker_helpers:rpc(Config, 0, ets, whereis, [T])
    end,
    JournalFiles = filename:join(
                     [rabbit_ct_broker_helpers:rpc(
                        Config, 0, rabbit_plugins,
                        user_provided_plugins_data_dir, []),
                      "rabbit_delayed_message", "leveled",
                      "journal", "journal_files"]),
    %% book_destroy/1 empties the journal and ledger dirs but leaves
    %% the empty parent directories on disk, so the test asserts on
    %% file count rather than directory existence.
    JournalFileCount = fun() ->
        case rabbit_ct_broker_helpers:rpc(
               Config, 0, file, list_dir, [JournalFiles]) of
            {ok, Files}     -> length(Files);
            {error, enoent} -> 0
        end
    end,
    %% The seshat group holding the per-exchange counters. Its table is
    %% anonymous, so it is reached through the term seshat registers for it.
    CountersGroup = fun() ->
        rabbit_ct_broker_helpers:rpc(
          Config, 0, persistent_term, get,
          [{seshat_counters_server, rabbitmq_delayed_message_exchange},
           undefined])
    end,

    Chan = rabbit_ct_client_helpers:open_channel(Config),
    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    setup_fabric(Chan, make_exchange(Ex, <<"topic">>), make_queue(Q), <<"a.*.c">>),

    %% Publish one delayed message so the Leveled store has data on
    %% disk and the index ETS table has a key.
    amqp_channel:call(Chan, #'confirm.select'{}),
    publish_messages(Chan, Ex, <<"a.b.c">>, [60000]),
    amqp_channel:wait_for_confirms_or_die(Chan),

    %% Pre-conditions: both the projection tables and the Leveled state
    %% (index ETS and on-disk journal files) exist.
    [?assertNotEqual(undefined, EtsWhereis(T)) || T <- TrieTabs],
    ?assertNotEqual(undefined, EtsWhereis(LeveledIndex)),
    ?assertNotEqual(undefined, CountersGroup()),
    ?assert(JournalFileCount() > 0),

    amqp_channel:call(Chan, #'exchange.delete'{exchange = Ex}),
    amqp_channel:call(Chan, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan),

    %% Disable: cleanup steps unregister the projection and tear down
    %% the Leveled store (the gen_server's terminate/2 calls
    %% rabbit_delayed_message_leveled:disable_plugin/0 which destroys
    %% the bookie's on-disk data).
    ok = rabbit_ct_broker_helpers:disable_plugin(
           Config, 0, rabbitmq_delayed_message_exchange),
    [?awaitMatch(undefined, EtsWhereis(T), 5000) || T <- TrieTabs],
    ?awaitMatch(undefined, EtsWhereis(LeveledIndex), 5000),
    ?awaitMatch(undefined, CountersGroup(), 5000),
    ?awaitMatch(0, JournalFileCount(), 5000),

    %% Re-enable: both pieces of state come back. Registration is
    %% idempotent for the projection; the Leveled store is recreated
    %% fresh by setup/0.
    ok = rabbit_ct_broker_helpers:enable_plugin(
           Config, 0, rabbitmq_delayed_message_exchange),
    [?awaitMatch(T when T =/= undefined, EtsWhereis(Tab), 5000)
     || Tab <- TrieTabs],
    ?awaitMatch(T when T =/= undefined, EtsWhereis(LeveledIndex), 10000),
    ?awaitMatch(T when T =/= undefined, CountersGroup(), 10000),
    ok.

%% Regression: removing a topic binding must also remove it from the
%% Khepri topic trie projection, so further publishes do not route.
routing_topic_unbind_stops_routing(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),
    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    BK = <<"a.*.c">>,
    setup_fabric(Chan, make_exchange(Ex, <<"topic">>), make_queue(Q), BK),
    amqp_channel:call(Chan, #'confirm.select'{}),

    %% Before unbind: message routes.
    publish_messages(Chan, Ex, <<"a.b.c">>, [0]),
    amqp_channel:wait_for_confirms_or_die(Chan),
    #'queue.declare_ok'{message_count = C1} =
        amqp_channel:call(Chan, make_queue(Q)),
    ?assertEqual(1, C1),

    #'queue.purge_ok'{} =
        amqp_channel:call(Chan, #'queue.purge'{queue = Q}),
    #'queue.unbind_ok'{} =
        amqp_channel:call(Chan, #'queue.unbind'{queue = Q,
                                                exchange = Ex,
                                                routing_key = BK}),

    %% After unbind: no routing.
    publish_messages(Chan, Ex, <<"a.b.c">>, [0]),
    amqp_channel:wait_for_confirms_or_die(Chan),
    #'queue.declare_ok'{message_count = C2} =
        amqp_channel:call(Chan, make_queue(Q)),
    ?assertEqual(0, C2),
    ok.

%% Regression for the equivalent of rabbitmq/rabbitmq-server#16271: with
%% exchange-scoped trie roots, an empty binding key on one exchange must
%% not capture messages published with an empty routing key to a
%% different exchange.
routing_topic_empty_binding_key_isolated(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),
    Ex1 = make_exchange_name(Config, "1"),
    Ex2 = make_exchange_name(Config, "2"),
    Q = make_queue_name(Config, "1"),
    setup_fabric(Chan, make_exchange(Ex1, <<"topic">>), make_queue(Q), <<>>),
    declare_exchange(Chan, make_exchange(Ex2, <<"topic">>)),
    amqp_channel:call(Chan, #'confirm.select'{}),

    %% An empty routing key published to the unbound exchange must not
    %% cross-route to the queue bound to the other exchange.
    publish_messages(Chan, Ex2, <<>>, [0]),
    amqp_channel:wait_for_confirms_or_die(Chan),
    #'queue.declare_ok'{message_count = C1} =
        amqp_channel:call(Chan, make_queue(Q)),
    ?assertEqual(0, C1),

    %% The same publish to the bound exchange routes.
    publish_messages(Chan, Ex1, <<>>, [0]),
    amqp_channel:wait_for_confirms_or_die(Chan),
    #'queue.declare_ok'{message_count = C2} =
        amqp_channel:call(Chan, make_queue(Q)),
    ?assertEqual(1, C2),

    %% Unbinding the empty key stops routing. Zero words means the root
    %% is also the leaf, so the trie GC has no edges to prune.
    #'queue.unbind_ok'{} =
        amqp_channel:call(Chan, #'queue.unbind'{queue = Q,
                                                exchange = Ex1,
                                                routing_key = <<>>}),
    publish_messages(Chan, Ex1, <<>>, [0]),
    amqp_channel:wait_for_confirms_or_die(Chan),
    #'queue.declare_ok'{message_count = C3} =
        amqp_channel:call(Chan, make_queue(Q)),
    ?assertEqual(1, C3),

    amqp_channel:call(Chan, #'exchange.delete'{exchange = Ex1}),
    amqp_channel:call(Chan, #'exchange.delete'{exchange = Ex2}),
    amqp_channel:call(Chan, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

routing_topic_hash_wildcards(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),
    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    setup_fabric(Chan, make_exchange(Ex, <<"topic">>), make_queue(Q),
                 <<"#.#">>),

    RK = iolist_to_binary(lists:join(<<".">>, lists:duplicate(32, <<"w">>))),
    XName = rabbit_misc:r(<<"/">>, exchange, Ex),
    %% Without the seen-state check, the queue is returned once per way
    %% the first '#' can split the routing key.
    ?assertEqual([rabbit_misc:r(<<"/">>, queue, Q)],
                 rabbit_ct_broker_helpers:rpc(
                   Config, 0, rabbit_delayed_message_topic_trie, match,
                   [XName, RK])),

    amqp_channel:call(Chan, #'confirm.select'{}),
    publish_messages(Chan, Ex, RK, [0]),
    amqp_channel:wait_for_confirms_or_die(Chan),
    #'queue.declare_ok'{message_count = C} =
        amqp_channel:call(Chan, make_queue(Q)),
    ?assertEqual(1, C),

    process_flag(trap_exit, true),
    ?assertExit({{shutdown, {server_initiated_close, 406, _}}, _},
                amqp_channel:call(Chan, #'queue.bind'{queue = Q,
                                                      exchange = Ex,
                                                      routing_key = <<"#.#.#">>})),

    Chan2 = rabbit_ct_client_helpers:open_channel(Config),
    amqp_channel:call(Chan2, #'exchange.delete'{exchange = Ex}),
    amqp_channel:call(Chan2, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan2),
    ok.

%% The node boots with the delayed_message_topic_projection_v2 feature
%% flag disabled (see init_per_group/2), so topic routing starts on the
%% v1 single-table projection. Enabling the flag at runtime must migrate
%% routing to the v2 tables via the enable/post_enable callbacks without
%% breaking bindings created before the migration.
topic_projection_v1_to_v2_migration(Config) ->
    FFlag = delayed_message_topic_projection_v2,
    TrieV1 = rabbit_delayed_message_topic_trie,
    TrieTabsV2 = [rabbit_delayed_message_topic_trie_v2,
                  rabbit_delayed_message_topic_binding_v2],
    EtsWhereis = fun(T) ->
        rabbit_ct_broker_helpers:rpc(Config, 0, ets, whereis, [T])
    end,

    %% Pre-conditions: only the v1 projection is registered.
    ?assertNot(rabbit_ct_broker_helpers:is_feature_flag_enabled(
                 Config, FFlag)),
    ?assertNotEqual(undefined, EtsWhereis(TrieV1)),
    [?assertEqual(undefined, EtsWhereis(T)) || T <- TrieTabsV2],

    Chan = rabbit_ct_client_helpers:open_channel(Config),
    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    BK = <<"a.*.c">>,
    setup_fabric(Chan, make_exchange(Ex, <<"topic">>), make_queue(Q), BK),
    amqp_channel:call(Chan, #'confirm.select'{}),

    %% Routing works on the v1 path.
    publish_messages(Chan, Ex, <<"a.b.c">>, [0]),
    amqp_channel:wait_for_confirms_or_die(Chan),
    #'queue.declare_ok'{message_count = C1} =
        amqp_channel:call(Chan, make_queue(Q)),
    ?assertEqual(1, C1),

    %% Enabling the flag registers the v2 projection (backfilled from
    %% the Khepri store contents) and unregisters the v1 one.
    ok = rabbit_ct_broker_helpers:enable_feature_flag(Config, FFlag),
    [?awaitMatch(T when T =/= undefined, EtsWhereis(Tab), 5000)
     || Tab <- TrieTabsV2],
    ?awaitMatch(undefined, EtsWhereis(TrieV1), 5000),

    %% The binding created before the migration still routes, now via
    %% the v2 tables.
    publish_messages(Chan, Ex, <<"a.z.c">>, [0]),
    amqp_channel:wait_for_confirms_or_die(Chan),
    #'queue.declare_ok'{message_count = C2} =
        amqp_channel:call(Chan, make_queue(Q)),
    ?assertEqual(2, C2),

    %% Unbinding after the migration stops routing.
    #'queue.unbind_ok'{} =
        amqp_channel:call(Chan, #'queue.unbind'{queue = Q,
                                                exchange = Ex,
                                                routing_key = BK}),
    publish_messages(Chan, Ex, <<"a.b.c">>, [0]),
    amqp_channel:wait_for_confirms_or_die(Chan),
    #'queue.declare_ok'{message_count = C3} =
        amqp_channel:call(Chan, make_queue(Q)),
    ?assertEqual(2, C3),

    amqp_channel:call(Chan, #'exchange.delete'{exchange = Ex}),
    amqp_channel:call(Chan, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

routing_direct(Config) ->
    BKs = [<<"mykey">>],
    RKs = [<<"mykey">>, <<"noroute">>, <<"mykey">>],
    %% all except <<"noroute">> should be routed.
    Count = 2,
    routing_test0(Config, BKs, RKs, <<"direct">>, Count).

routing_fanout(Config) ->
    BKs = [<<"mykey">>, <<>>, <<"otherkey">>],
    RKs = [<<"mykey">>, <<"noroute">>, <<"mykey">>],
    %% all except <<"noroute">> should be routed.
    Count = 3,
    routing_test0(Config, BKs, RKs, <<"fanout">>, Count).

routing_test0(Config, BKs, RKs, ExType, Count) ->
    Chan =  rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    ct:pal("Exchange name: ~p ; Queue name: ~p ;", [Ex, Q]),

    [setup_fabric(Chan, make_exchange(Ex, ExType), make_queue(Q), BRK) ||
        BRK <- BKs],

    %% message delay will be 0, we are testing routing here
    Msgs = [0],

    amqp_channel:call(Chan, #'confirm.select'{}),

    [publish_messages(Chan, Ex, K, Msgs) ||
        K <- RKs],

    % ensure that the messages have been delivered to the queues
    % before asking for the message count
    amqp_channel:wait_for_confirms_or_die(Chan),

    #'queue.declare_ok'{message_count = MCount} =
        amqp_channel:call(Chan, make_queue(Q)),

    ?assertEqual(Count, MCount),

    amqp_channel:call(Chan, #'exchange.delete' { exchange = Ex }),
    amqp_channel:call(Chan, #'queue.delete' { queue = Q }),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

e2e_nodelay(Config) ->
    %% message delay will be 0,
    %% we are testing e2e without delays
    e2e_test0(Config, [0]).

e2e_delay(Config) ->
    e2e_test0(Config, [500, 100, 300, 200, 100, 400]).

e2e_test0(Config, Msgs) ->
    Chan =  rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Ex2 = make_exchange_name(Config, "2"),
    Q = make_queue_name(Config, "1"),

    declare_exchange(Chan, make_exchange(Ex, <<"direct">>)),

    setup_fabric(Chan, make_exchange(Ex2, <<"direct">>), make_queue(Q)),

    #'exchange.bind_ok'{} =
        amqp_channel:call(Chan, #'exchange.bind' {
                                   source      = Ex,
                                   destination = Ex2
                                  }),

    [] = get_publish_out_stat(Config),

    publish_messages(Chan, Ex, Msgs),

    {ok, Result} = consume(Chan, Q, Msgs),
    Sorted = lists:sort(Msgs),
    ?assertEqual(Sorted, Result),

    PublishOutCount = length(Msgs),
    case rabbit_ct_helpers:get_config(Config, collect_statistics, none) of
        fine ->
            ?assertMatch([{_, PublishOutCount, _}], get_publish_out_stat(Config));
        _ ->
            ?assertMatch([], get_publish_out_stat(Config))
    end,

    amqp_channel:call(Chan, #'exchange.delete' { exchange = Ex }),
    amqp_channel:call(Chan, #'exchange.delete' { exchange = Ex2 }),
    amqp_channel:call(Chan, #'queue.delete' { queue = Q }),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

delay_order(Config) ->
    Chan =  rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_exchange(Ex, <<"direct">>), make_queue(Q)),

    Msgs = [500, 100, 300, 200, 100, 400],

    publish_messages(Chan, Ex, Msgs),

    {ok, Result} = consume(Chan, Q, Msgs),
    Sorted = lists:sort(Msgs),
    ?assertEqual(Sorted, Result),

    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

delayed_messages_count(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_exchange(Ex, <<"direct">>), make_queue(Q)),

    %% Messages expiring while the policy is set would lower the counts, so
    %% routing is blocked until the counts are checked.
    ok = block(Config, 0),

    Msgs = [500, 200, 300, 200, 300, 400],

    publish_messages(Chan, Ex, Msgs),

    %% Publishing is asynchronous, so the count settles shortly after.
    ?awaitMatch(6, messages_delayed(Config, <<"/">>, Ex), 3000),

    %% Set a policy for the exchange
    PolicyName = make_policy_name(Config, "1"),
    rabbit_ct_broker_helpers:set_policy(
      Config, 0, PolicyName, <<"^", Ex/binary>>, <<"exchanges">>, [{<<"alternate-exchange">>, <<"altex">>}]),

    %% Same message count returned for modified exchange
    ?assertEqual(6, messages_delayed(Config, <<"/">>, Ex)),

    ok = unblock(Config, 0),
    consume(Chan, Q, Msgs),

    ?awaitMatch(0, messages_delayed(Config, <<"/">>, Ex), 5000),

    rabbit_ct_broker_helpers:clear_policy(Config, 0, PolicyName),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

prometheus_delayed_messages_per_exchange(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex1 = make_exchange_name(Config, "1"),
    Q1 = make_queue_name(Config, "1"),
    Ex2 = make_exchange_name(Config, "2"),
    Q2 = make_queue_name(Config, "2"),
    %% A plain exchange must not be reported by the collector.
    PlainEx = make_exchange_name(Config, "plain"),
    PlainQ = make_queue_name(Config, "plain"),

    setup_fabric(Chan, make_exchange(Ex1, <<"direct">>), make_queue(Q1)),
    setup_fabric(Chan, make_exchange(Ex2, <<"direct">>), make_queue(Q2)),
    setup_fabric(Chan,
                 #'exchange.declare'{exchange = PlainEx, type = <<"direct">>},
                 make_queue(PlainQ)),

    Msgs1 = [5000, 5000, 5000],
    Msgs2 = [5000, 5000],
    publish_messages(Chan, Ex1, Msgs1),
    publish_messages(Chan, Ex2, Msgs2),
    publish_messages(Chan, PlainEx, [5000]),

    %% Publishing is asynchronous, so the counts settle shortly after.
    ?awaitMatch(3, delayed_count(Config, <<"/">>, Ex1), 3000),
    ?awaitMatch(2, delayed_count(Config, <<"/">>, Ex2), 3000),
    %% A plain exchange never delays messages, so it is never reported.
    ?assertEqual(undefined, delayed_count(Config, <<"/">>, PlainEx)),

    %% The payload of every published message is term_to_binary(Delay).
    PayloadSize = byte_size(term_to_binary(5000)),
    ?assertEqual(3 * PayloadSize, delayed_bytes(Config, <<"/">>, Ex1)),
    ?assertEqual(2 * PayloadSize, delayed_bytes(Config, <<"/">>, Ex2)),
    ?assertEqual(undefined, delayed_bytes(Config, <<"/">>, PlainEx)),

    assert_metric_family(Config, Ex1, 3, 3 * PayloadSize),

    consume(Chan, Q1, Msgs1),
    consume(Chan, Q2, Msgs2),

    ?awaitMatch(0, delayed_count(Config, <<"/">>, Ex1), 5000),
    ?awaitMatch(0, delayed_count(Config, <<"/">>, Ex2), 5000),
    %% Draining an exchange releases its bytes as well.
    ?assertEqual(0, delayed_bytes(Config, <<"/">>, Ex1)),
    ?assertEqual(0, delayed_bytes(Config, <<"/">>, Ex2)),

    delete_exchange(Chan, Ex1),
    delete_exchange(Chan, Ex2),
    delete_exchange(Chan, PlainEx),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

prometheus_delayed_messages_vhost_filter(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_exchange(Ex, <<"direct">>), make_queue(Q)),

    Msgs = [5000, 5000],
    publish_messages(Chan, Ex, Msgs),

    ?awaitMatch(2, delayed_count(Config, <<"/">>, Ex), 3000),
    case collect_metric_families(Config, [delayed_exchange_metrics], [<<"/">>]) of
        unavailable ->
            ct:log("The prometheus application is unavailable on the node, "
                   "skipping vhost filter assertions");
        MFs ->
            assert_metric(MFs, <<"rabbitmq_detailed_delayed_messages">>, Ex, 2),
            %% Filtering on another vhost hides every series.
            ?assertEqual([], collect_metric_families(
                               Config, [delayed_exchange_metrics], [<<"other">>]))
    end,

    consume(Chan, Q, Msgs),

    delete_exchange(Chan, Ex),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

%% Counters of a deleted exchange are dropped: no metric can be attributed to
%% an exchange that no longer exists, even if some of its messages are still
%% delayed on disk.
counters_removed_on_exchange_delete(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    %% A dedicated exchange name: the messages left behind by this test would
    %% otherwise decrease the counters of an exchange declared by a later one.
    Ex = make_exchange_name(Config, "deleted"),
    Q = make_queue_name(Config, "deleted"),

    setup_fabric(Chan, make_exchange(Ex, <<"direct">>), make_queue(Q)),

    Delay = 3000,
    publish_messages(Chan, Ex, [Delay, Delay]),
    ?awaitMatch(2, delayed_count(Config, <<"/">>, Ex), 3000),

    delete_exchange(Chan, Ex),
    %% The exchange type callback only fires on the node handling the delete,
    %% which then tells every node to drop its counters, so this is async.
    ?awaitMatch(undefined, exchange_counters(Config, <<"/">>, Ex), 3000),

    %% The messages left behind then expire with no counters left to decrease.
    %% That must not disturb the server: a crash would restart it, and the
    %% counters of the deleted exchange would be rebuilt from the store.
    timer:sleep(Delay + 2000),
    ?assertEqual(undefined, exchange_counters(Config, <<"/">>, Ex)),

    #'queue.delete_ok'{} = amqp_channel:call(Chan, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

counter_survives_restart(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    MsgCount = 5,
    Msgs = lists:duplicate(MsgCount, 30000),

    %% Publisher confirms ensure every message is persisted before the restart.
    amqp_channel:call(Chan, #'confirm.select'{}),
    publish_messages(Chan, Ex, Msgs),
    amqp_channel:wait_for_confirms_or_die(Chan),

    rabbit_ct_broker_helpers:restart_node(Config, 0),

    Chan2 = rabbit_ct_client_helpers:open_channel(Config),

    FilterEx = fun(X) ->
        {resource, <<"/">>, exchange, Ex} == proplists:get_value(name, X)
    end,
    Exchanges = rabbit_ct_broker_helpers:rpc(Config, 0,
                    rabbit_exchange, info_all, [<<"/">>]),
    [Exchange] = lists:filter(FilterEx, Exchanges),
    {messages_delayed, MsgCount} = proplists:lookup(messages_delayed, Exchange),

    %% The byte counter is rebuilt from the payload size kept in the Leveled
    %% ledger head, so it has to survive the restart along with the count.
    ?assertEqual(MsgCount * byte_size(term_to_binary(30000)),
                 delayed_bytes(Config, <<"/">>, Ex)),

    {ok, _} = consume(Chan2, Q, Msgs),
    amqp_channel:call(Chan2, #'exchange.delete'{exchange = Ex}),
    amqp_channel:call(Chan2, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan2),
    ok.

node_restart_before_delay_expires(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    %% Here, we suppose the node will be restarted before all messages
    %% are actually queued.
    Msgs = [5000, 10000, 3000, 2000, 15000, 1000, 4000],
    publish_messages(Chan, Ex, Msgs),
    rabbit_ct_broker_helpers:restart_node(Config, 0),

    Chan2 =  rabbit_ct_client_helpers:open_channel(Config),

    {ok, Result} = consume(Chan2, Q, Msgs),
    Sorted = lists:sort(Msgs),
    ?assertEqual(Sorted, Result),

    amqp_channel:call(Chan2, #'exchange.delete' { exchange = Ex }),
    amqp_channel:call(Chan2, #'queue.delete' { queue = Q }),

    rabbit_ct_client_helpers:close_channel(Chan2),

    ok.

node_restart_after_delay_expires(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    Msgs = [5000, 1000, 3000, 2000, 1000, 4000],

    publish_messages(Chan, Ex, Msgs),

    timer:sleep(lists:max(Msgs) + 3000),
    rabbit_ct_broker_helpers:restart_node(Config, 0),

    Chan2 =  rabbit_ct_client_helpers:open_channel(Config),

    {ok, Result} = consume(Chan2, Q, Msgs),
    Sorted = lists:sort(Msgs),
    ?assertEqual(Sorted, Result),

    amqp_channel:call(Chan2, #'exchange.delete' { exchange = Ex }),
    amqp_channel:call(Chan2, #'queue.delete' { queue = Q }),

    rabbit_ct_client_helpers:close_channel(Chan2),

    ok.

string_delay_header(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = <<"e3">>,
    Q = <<"q1">>,

    setup_fabric(Chan, make_exchange(Ex, <<"direct">>), make_queue(Q)),

    Msgs = [500, 100, 300, 200, 100, 400],

    publish_messages(Chan, Ex, <<>>, Msgs, longstr),

    {ok, Result} = consume(Chan, Q, Msgs),
    Sorted = lists:sort(Msgs),
    ?assertEqual(Sorted, Result),

    ok.

%% While routing is blocked, no delayed message of any exchange is routed when
%% it expires; unblocking routes them all in delay order. Messages without a
%% delay are routed as usual.
block_and_unblock(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex1 = make_exchange_name(Config, "1"),
    Q1 = make_queue_name(Config, "1"),
    Ex2 = make_exchange_name(Config, "2"),
    Q2 = make_queue_name(Config, "2"),

    setup_fabric(Chan, make_exchange(Ex1, <<"direct">>), make_queue(Q1)),
    setup_fabric(Chan, make_exchange(Ex2, <<"direct">>), make_queue(Q2)),

    %% Published before the block, so the server has a timer running for
    %% it when routing gets blocked.
    publish_messages(Chan, Ex1, [1000]),
    ?awaitMatch(1, messages_delayed(Config, <<"/">>, Ex1), 3000),

    ?assertNot(is_blocked(Config, 0)),
    ok = block(Config, 0),
    ?assert(is_blocked(Config, 0)),
    %% Blocking again is a no-op.
    ok = block(Config, 0),

    publish_messages(Chan, Ex1, [300, 100]),
    publish_messages(Chan, Ex2, [200]),
    ?awaitMatch(3, messages_delayed(Config, <<"/">>, Ex1), 3000),
    ?awaitMatch(1, messages_delayed(Config, <<"/">>, Ex2), 3000),

    %% A message without a delay is not held back.
    publish_messages(Chan, Ex2, [0]),
    ?awaitMatch(1, queue_message_count(Chan, Q2), 3000),

    timer:sleep(2000),
    ?assertEqual(0, queue_message_count(Chan, Q1)),
    ?assertEqual(1, queue_message_count(Chan, Q2)),
    ?assertEqual(3, messages_delayed(Config, <<"/">>, Ex1)),
    ?assertEqual(1, messages_delayed(Config, <<"/">>, Ex2)),

    ok = unblock(Config, 0),
    ?assertNot(is_blocked(Config, 0)),
    %% Unblocking again is a no-op.
    ok = unblock(Config, 0),

    {ok, Result1} = consume(Chan, Q1, [100, 300, 1000]),
    ?assertEqual([100, 300, 1000], Result1),
    {ok, Result2} = consume(Chan, Q2, [0, 200]),
    ?assertEqual([0, 200], Result2),
    ?awaitMatch(0, messages_delayed(Config, <<"/">>, Ex1), 3000),
    ?awaitMatch(0, messages_delayed(Config, <<"/">>, Ex2), 3000),

    delete_exchange(Chan, Ex1),
    delete_exchange(Chan, Ex2),
    #'queue.delete_ok'{} = amqp_channel:call(Chan, #'queue.delete'{queue = Q1}),
    #'queue.delete_ok'{} = amqp_channel:call(Chan, #'queue.delete'{queue = Q2}),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

%% The block is persisted: a node restarting while blocked comes back
%% blocked, and keeps the messages that expired.
block_survives_restart(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    ok = block(Config, 0),

    Msgs = [400, 100, 300, 200],
    amqp_channel:call(Chan, #'confirm.select'{}),
    publish_messages(Chan, Ex, Msgs),
    amqp_channel:wait_for_confirms_or_die(Chan),
    timer:sleep(lists:max(Msgs) + 500),

    rabbit_ct_broker_helpers:restart_node(Config, 0),
    Chan2 = rabbit_ct_client_helpers:open_channel(Config),

    ?assert(is_blocked(Config, 0)),
    timer:sleep(1000),
    ?assertEqual(0, queue_message_count(Chan2, Q)),
    ?assertEqual(4, messages_delayed(Config, <<"/">>, Ex)),

    ok = unblock(Config, 0),
    {ok, Result} = consume(Chan2, Q, Msgs),
    ?assertEqual(lists:sort(Msgs), Result),

    delete_exchange(Chan2, Ex),
    #'queue.delete_ok'{} = amqp_channel:call(Chan2, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan2),
    ok.

%% The delayed message server restarted by its supervisor reads the block
%% back from disk.
block_survives_server_crash(Config) ->
    ok = block(Config, 0),
    Pid = rabbit_ct_broker_helpers:rpc(Config, 0, erlang, whereis,
                                       [rabbit_delayed_message]),
    true = rabbit_ct_broker_helpers:rpc(Config, 0, erlang, exit,
                                        [Pid, kill]),
    ?awaitMatch(Pid1 when is_pid(Pid1) andalso Pid1 =/= Pid,
                rabbit_ct_broker_helpers:rpc(Config, 0, erlang, whereis,
                                             [rabbit_delayed_message]),
                5000),
    ?assert(is_blocked(Config, 0)),
    ok = unblock(Config, 0),
    ?assertNot(is_blocked(Config, 0)),
    ok.

%% The block is a marker file, present while blocked. On RabbitMQ 3.13 the
%% Mnesia to Khepri migration deletes the content of the data directory, so
%% the file must live outside of it.
block_file_is_outside_data_dir(Config) ->
    File = block_file(Config),
    DataDir = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit, data_dir, []),
    ?assertNot(lists:prefix(DataDir ++ "/", File)),

    ?assertNot(filelib:is_regular(File)),
    ok = block(Config, 0),
    ?assert(filelib:is_regular(File)),
    ok = unblock(Config, 0),
    ?assertNot(filelib:is_regular(File)),
    ok.

%% An operator can block a node that is down by creating the marker file:
%% the node starts blocked.
block_file_created_while_node_is_down(Config) ->
    File = block_file(Config),
    rabbit_ct_broker_helpers:stop_node(Config, 0),
    ok = filelib:ensure_dir(File),
    ok = file:write_file(File, <<>>),
    rabbit_ct_broker_helpers:start_node(Config, 0),
    ?assert(is_blocked(Config, 0)),
    ok = unblock(Config, 0),
    ?assertNot(filelib:is_regular(File)),
    ok.

%% A block holds back only the messages delayed on its node: delayed
%% messages are stored on the node that accepted the publish.
block_is_per_node(Config) ->
    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    Ch0 = rabbit_ct_client_helpers:open_channel(Config, 0),
    setup_fabric(Ch0, make_durable_exchange(Ex, <<"direct">>),
                 make_quorum_queue(Q)),

    ok = block(Config, 0),
    ?assert(is_blocked(Config, 0)),
    ?assertNot(is_blocked(Config, 1)),

    publish_confirmed(Config, 0, Ex, 300),
    publish_confirmed(Config, 1, Ex, 400),
    %% Only the message delayed on node 1 is routed.
    ?awaitMatch(1, queue_message_count(Ch0, Q), 5000),
    timer:sleep(1000),
    ?assertEqual(1, queue_message_count(Ch0, Q)),

    ok = unblock(Config, 0),
    ?awaitMatch(2, queue_message_count(Ch0, Q), 5000),

    delete_exchange(Ch0, Ex),
    #'queue.delete_ok'{} = amqp_channel:call(Ch0, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Ch0),
    ok.

%% Every node is blocked, and holds some delayed messages; a node restarted
%% while blocked comes back blocked, and unblocking every node releases them
%% all.
block_every_node_survives_remote_restart(Config) ->
    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    Ch0 = rabbit_ct_client_helpers:open_channel(Config, 0),
    setup_fabric(Ch0, make_durable_exchange(Ex, <<"direct">>),
                 make_quorum_queue(Q)),
    Nodes = [0, 1, 2],

    [ok = block(Config, N) || N <- Nodes],
    [?assert(is_blocked(Config, N)) || N <- Nodes],

    Msgs = [{0, 300}, {1, 400}, {2, 500}, {2, 200}],
    [publish_confirmed(Config, Node, Ex, Delay) || {Node, Delay} <- Msgs],
    timer:sleep(1500),
    ?assertEqual(0, queue_message_count(Ch0, Q)),

    rabbit_ct_broker_helpers:restart_node(Config, 2),
    ?assert(is_blocked(Config, 2)),
    timer:sleep(1000),
    ?assertEqual(0, queue_message_count(Ch0, Q)),

    [ok = unblock(Config, N) || N <- Nodes],
    [?assertNot(is_blocked(Config, N)) || N <- Nodes],
    ?awaitMatch(4, queue_message_count(Ch0, Q), 10000),

    delete_exchange(Ch0, Ex),
    #'queue.delete_ok'{} = amqp_channel:call(Ch0, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Ch0),
    ok.

block(Config, Node) ->
    rabbit_ct_broker_helpers:rpc(Config, Node, rabbit_delayed_message,
                                 block_routing, []).

unblock(Config, Node) ->
    rabbit_ct_broker_helpers:rpc(Config, Node, rabbit_delayed_message,
                                 unblock_routing, []).

is_blocked(Config, Node) ->
    rabbit_ct_broker_helpers:rpc(Config, Node, rabbit_delayed_message,
                                 is_routing_blocked, []).

%% The nodes run on the test host, so the test reads the marker file
%% directly.
block_file(Config) ->
    DataDir = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit, data_dir, []),
    filename:join(DataDir ++ "-delayed-message-exchange", "routing_blocked").

publish_confirmed(Config, Node, Ex, Delay) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config, Node),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    publish_messages(Ch, Ex, [Delay]),
    true = amqp_channel:wait_for_confirms(Ch, 5000),
    rabbit_ct_client_helpers:close_channel(Ch).

make_quorum_queue(Q) ->
    QR = make_durable_queue(Q),
    QR#'queue.declare'{
      arguments = [{<<"x-queue-type">>, longstr, <<"quorum">>}]
     }.

queue_message_count(Chan, Q) ->
    #'queue.declare_ok'{message_count = N} =
        amqp_channel:call(Chan, #'queue.declare'{queue = Q, passive = true}),
    N.

setup_fabric(Chan, ExDeclare, QueueDeclare) ->
    setup_fabric(Chan, ExDeclare, QueueDeclare, <<>>).

setup_fabric(Chan,
             ExDeclare = #'exchange.declare'{exchange = Ex},
             QueueDeclare,
             RK) ->
    declare_exchange(Chan, ExDeclare),

    #'queue.declare_ok'{queue = Q} =
        amqp_channel:call(Chan, QueueDeclare),

    #'queue.bind_ok'{} =
        amqp_channel:call(Chan, #'queue.bind' {
                                   queue       = Q,
                                   exchange    = Ex,
                                   routing_key = RK
                                  }).

declare_exchange(Chan, ExDeclare) ->
    #'exchange.declare_ok'{} =
        amqp_channel:call(Chan, ExDeclare).

publish_messages(Chan, Ex, Msgs) ->
    publish_messages(Chan, Ex, <<>>, Msgs).

publish_messages(Chan, Ex, RK, Msgs) ->
    publish_messages(Chan, Ex, RK, Msgs, signedint).

publish_messages(Chan, Ex, RK, Msgs, HeaderType) ->
        [amqp_channel:call(Chan,
                           #'basic.publish'{exchange = Ex,
                                            routing_key = RK},
                           make_msg(HeaderType, V)) || V <- Msgs].

consume(Chan, Q, Msgs) ->
    #'basic.consume_ok'{} =
        amqp_channel:subscribe(Chan, #'basic.consume'{queue  = Q,
                                                      no_ack = true}, self()),
    collect(length(Msgs), lists:max(Msgs) + 3000).

collect(N, Timeout) ->
    collect(0, N, Timeout, []).

collect(N, N, _Timeout, Acc) ->
    {ok, lists:reverse(Acc)};
collect(Curr, N, Timeout, Acc) ->
    receive {#'basic.deliver'{},
             #amqp_msg{payload = Bin}} ->
            collect(Curr+1, N, Timeout, [binary_to_term(Bin) | Acc])
    after Timeout ->
            {error, {timeout, Acc}}
    end.

make_queue(Q) ->
    #'queue.declare' {
       queue       = Q
      }.

make_durable_queue(Q) ->
    QR = make_queue(Q),
    QR#'queue.declare'{
      durable     = true,
      auto_delete = false
     }.

make_exchange(Ex, Type) ->
    #'exchange.declare'{
       exchange    = Ex,
       type        = <<"x-delayed-message">>,
       arguments   = [{<<"x-delayed-type">>,
                       longstr, Type}]
      }.

make_durable_exchange(Ex, Type) ->
    ER = make_exchange(Ex, Type),
    ER#'exchange.declare'{
      durable     = true,
      auto_delete = false
     }.

make_msg(HeaderType, V) ->
    #amqp_msg{props = #'P_basic'{
                         delivery_mode = 2,
                         headers = make_h(HeaderType, V)},
              payload = term_to_binary(V)}.

make_h(V) ->
    make_h(signedint, V).

make_h(signedint, V) ->
    [{<<"x-delay">>, signedint, V}];
make_h(longstr, V) ->
    [{<<"x-delay">>, longstr, integer_to_binary(V)}].

tests(Module, Timeout) ->
    {foreach, fun() -> ok end,
     [{timeout, Timeout, fun () -> Module:F() end} ||
         {F, _Arity} <- proplists:get_value(exports, Module:module_info()),
         string:right(atom_to_list(F), 5) =:= "_test"]}.

make_exchange_name(Config, Suffix) ->
    B = rabbit_ct_helpers:get_config(Config, test_resource_name),
    erlang:list_to_binary("x-" ++ B ++ "-" ++ Suffix).

make_queue_name(Config, Suffix) ->
    B = rabbit_ct_helpers:get_config(Config, test_resource_name),
    erlang:list_to_binary("q-" ++ B ++ "-" ++ Suffix).

make_policy_name(Config, Suffix) ->
    B = rabbit_ct_helpers:get_config(Config, test_resource_name),
    erlang:list_to_binary("p-" ++ B ++ "-" ++ Suffix).

delete_exchange(Chan, Ex) ->
    #'exchange.delete_ok'{} =
        amqp_channel:call(Chan, #'exchange.delete'{exchange = Ex}).

exchange_counters(Config, VHost, Ex) ->
    XName = rabbit_misc:r(VHost, exchange, Ex),
    rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_delayed_message_counters,
                                 counters, [XName]).

messages_delayed(Config, VHost, Ex) ->
    Exchanges = rabbit_ct_broker_helpers:rpc(Config, 0,
                                             rabbit_exchange, info_all, [VHost]),
    XName = rabbit_misc:r(VHost, exchange, Ex),
    [Exchange] = [X || X <- Exchanges, proplists:get_value(name, X) == XName],
    proplists:get_value(messages_delayed, Exchange).

delayed_count(Config, VHost, Ex) ->
    counter_value(Config, VHost, Ex, delayed_messages).

delayed_bytes(Config, VHost, Ex) ->
    counter_value(Config, VHost, Ex, delayed_message_bytes).

counter_value(Config, VHost, Ex, Field) ->
    case exchange_counters(Config, VHost, Ex) of
        undefined -> undefined;
        Counters  -> maps:get(Field, Counters)
    end.

assert_metric_family(Config, Ex, ExpectedCount, ExpectedBytes) ->
    case collect_metric_families(Config, [delayed_exchange_metrics], undefined) of
        unavailable ->
            ct:log("The prometheus application is unavailable on the node, "
                   "skipping MetricFamily assertions");
        MFs ->
            %% seshat renders one metric family per counter field; the
            %% collector emits them in map iteration order.
            assert_metric(MFs, <<"rabbitmq_detailed_delayed_messages">>,
                          Ex, ExpectedCount),
            assert_metric(MFs, <<"rabbitmq_detailed_delayed_message_bytes">>,
                          Ex, ExpectedBytes),
            %% Nothing is collected unless the metric family is requested
            %% explicitly, i.e. with the `family' query parameter.
            ?assertEqual([], collect_metric_families(Config, [], undefined)),
            ?assertEqual([], collect_metric_families(Config, [queue_coarse_metrics],
                                                     undefined))
    end.

assert_metric(MFs, Name, Ex, Expected) ->
    [MF] = [MF || MF <- MFs, MF#'MetricFamily'.name =:= Name],
    ?assertEqual('GAUGE', MF#'MetricFamily'.type),
    ?assertEqual(Expected, metric_value(MF, Ex)).

%% Counter values are rendered as floats by seshat.
metric_value(MF, Ex) ->
    ExLabel = #'LabelPair'{name = <<"exchange">>, value = Ex},
    case [Value || #'Metric'{label = Labels, gauge = #'Gauge'{value = Value}}
                       <- MF#'MetricFamily'.metric,
                   lists:member(ExLabel, Labels)] of
        [Value] -> round(Value);
        []      -> undefined
    end.

collect_metric_families(Config, Families, VHosts) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, collect_metric_families,
                                 [Families, VHosts]).

%% Runs on the broker node. The collector reads its filters from the process
%% dictionary, exactly like rabbit_prometheus_handler sets them up, so they
%% must be set in the very process that calls collect_mf/2.
collect_metric_families(Families, VHosts) ->
    case code:ensure_loaded(prometheus_model_helpers) of
        {module, _} ->
            put(prometheus_mf_filter, Families),
            case VHosts of
                undefined -> ok;
                _         -> put(prometheus_vhost_filter, VHosts)
            end,
            put(collected_metric_families, []),
            Callback = fun(MF) ->
                           put(collected_metric_families,
                               [MF | get(collected_metric_families)])
                       end,
            ok = rabbit_delayed_message_prometheus:collect_mf(detailed, Callback),
            MFs = lists:reverse(erase(collected_metric_families)),
            erase(prometheus_mf_filter),
            erase(prometheus_vhost_filter),
            MFs;
        _ ->
            unavailable
    end.

get_publish_out_stat(Config) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, ets, tab2list, [channel_queue_exchange_metrics]).

reset_publish_out_stats(Config) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, ets, delete_all_objects, [channel_queue_exchange_metrics]).

get_collect_stats(Config) ->
    rabbit_ct_broker_helpers:rpc(
      Config, 0, application, get_env, [rabbit, collect_statistics, undefined]).

set_collect_stats(Config, undefined) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, unset_env, [rabbit, collect_statistics]);
set_collect_stats(Config, CollectStats) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, set_env, [rabbit, collect_statistics, CollectStats]).

refresh_config(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_delayed_message, refresh_config, []).

set_compaction_interval_seconds(Config, Seconds) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, set_env,
           [rabbitmq_delayed_message_exchange,
            journal_compaction_interval_seconds, Seconds]),
    refresh_config(Config).

unset_compaction_interval_seconds(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, unset_env,
           [rabbitmq_delayed_message_exchange,
            journal_compaction_interval_seconds]),
    refresh_config(Config).

%% Returns start_opts/1 as it looks with the given bookie options set in
%% the plugin's application environment, leaving the environment as it was.
with_bookie_opts(Config, Opts) ->
    [ok = rabbit_ct_broker_helpers:rpc(
            Config, 0, application, set_env,
            [rabbitmq_delayed_message_exchange, Key, Value])
     || {Key, Value} <- Opts],
    try
        rabbit_ct_broker_helpers:rpc(
          Config, 0, rabbit_delayed_message_leveled, start_opts,
          ["/tmp/unused"])
    after
        [ok = rabbit_ct_broker_helpers:rpc(
                Config, 0, application, unset_env,
                [rabbitmq_delayed_message_exchange, Key])
         || {Key, _Value} <- Opts]
    end.

%% The state record is
%% #state{timer, compaction_timer, stats_state, routing_blocked}.
compaction_timer(Config) ->
    {state, _Timer, TRef, _StatsState, _RoutingBlocked} =
        rabbit_ct_broker_helpers:rpc(
          Config, 0, sys, get_state, [rabbit_delayed_message]),
    TRef.

compaction_timer_remaining(Config) ->
    TRef = compaction_timer(Config),
    ?assert(is_reference(TRef)),
    Remaining = rabbit_ct_broker_helpers:rpc(
                  Config, 0, erlang, read_timer, [TRef]),
    ?assert(is_integer(Remaining)),
    Remaining.
