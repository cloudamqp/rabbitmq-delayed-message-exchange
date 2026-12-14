%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.

-module(rabbit_delayed_message_mgmt).

%% rabbitmq_management is optional: the behaviour is only used for discovery.
-behaviour(rabbit_mgmt_extension).
-compile(nowarn_undefined_behaviour).

-export([dispatcher/0, web_ui/0]).

dispatcher() -> [].

web_ui() -> [{javascript, <<"delayed_message.js">>}].
