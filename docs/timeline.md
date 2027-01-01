# Timeline

The timeline is a dated record of what happened around CPA: model launches, benchmark runs, provider outages, and changes to CPA itself. It explains why a chart moved. The panel page is Analytics > Timeline, and the usage, cost, health and quota charts mark the same events.

It needs enabled [analytics](analytics-operations.md). With analytics off, CPA records nothing and the endpoints answer like the other analytics endpoints.

## Classes and kinds

Every event has one kind, and the kind decides its class. Both are fixed in code.

| Class | Kinds | Where they come from |
| --- | --- | --- |
| Models | launched, updated, retired, price changed, added to CPA, removed from CPA | Launch dates, retirement and prices come from the models.dev catalog that CPA already downloads for pricing. Added, removed and updated compare CPA's own model catalog between refreshes. |
| Benchmarks | run, configuration changed, suite changed, published result, published suite | Runs and their changes are read from the [benchmark](benchmarks.md) results when asked. Published ones ship with CPA, each with a link to its source. |
| Providers | outage, overload, authentication rejected, service denied, limits changed | Outages, overloads, auth rejections and service denials are detected in stored requests. Limit changes are added by hand. |
| CPA | configuration changed, updated, restarted, stopped unexpectedly, credential added, removed, disabled or enabled, error, network issue | Recorded by CPA as they happen. |
| Other | note | Added by hand. |

An event is a point in time or a range, and a range may still be going on. `precision` says how exact the start is: `exact`, `day` when only the UTC date is known, or `noticed` when CPA saw the change some time after it happened, such as an edit made while CPA was stopped.

`origin` is `automatic`, `published` or `manual`. Only manual events can be edited or deleted.

## Detection rules

An outage is a run of at least 5 errors over at least 5 minutes without one success from the same provider in between. Only 5xx answers, timeouts and connections that could not be made count. Messages about overload and connections that broke off do not, because a provider under load does both. Neither do timeouts after an answer had started, or connections for which CPA's host had no route. Runs less than 15 minutes apart are one outage, and an hour without an error ends it. While an outage lasts, CPA records no overload for that provider. Errors during a CPA network issue, or within 5 minutes of it, do not count towards an outage.

For overloads and network issues, requests are grouped by provider into 5-minute periods. An incident opens when 2 of 3 consecutive periods are bad, and closes after an hour without a bad period in which at least 5 requests got through, or after 6 hours when there is too little traffic to tell. It ends with the last bad period.

CPA looks for incidents every few minutes and goes over the last 6 hours again each time. A recent event can therefore change or disappear, for example when a request that began during an apparent outage turns out to have succeeded. A request stored more than 6 hours late is not considered.

| Kind | What counts |
| --- | --- |
| Overload | At least 5 requests to a provider failed because its server broke down or could not be reached, and they are at least 30% of its requests |
| Network issue | At least 8 connections failed, they are at least 50% of all requests, and at least half of the requests to every provider failed to connect |
| Authentication rejected / Service denied | Any `provider.auth_rejected` or `provider.service_denied` error opens an incident immediately and closes after an hour without another occurrence. A rejected login is a warning, because the other credentials keep serving; a denied service is critical |

A server failure is a 5xx answer, a timeout, a connection that failed or broke off, or an overload error inside a response that had already started.

A model that never succeeded on a provider is left out of outage, overload and network rules, because the provider does not serve it or it is set up wrongly. `provider.auth_rejected` and `provider.service_denied` bypass that filter so newly added or always-denied credentials still appear.

A 429 limits the caller and does not count, unless its message says that the server is overloaded. Quota errors do not count either. After a failure CPA may answer further requests with the same error until a cooldown ends. Those replayed errors count towards the minimum number of failures once 2 requests in the period really failed, but not towards the percentage, which covers only requests that reached the provider. When only one provider is in use, failures on CPA's own side of the network count as a network issue, because there is no other provider to compare with.

Configuration changes list the settings that changed, never their values. Saves within 10 minutes of each other become one event. Credential changes are noticed within a few minutes, and several of one provider become one event.

A clean stop and start is a restart, or an update when the version differs. When the last run left no clean stop, the event covers the time since its last sign of life, which CPA saves once a minute. Restarts in quick succession become one event.

## How far back it goes

Launch dates and published results reach back to their real dates. Benchmark runs reach back to the first stored run. The first scan for outages, overloads and network issues covers all raw requests that analytics still has. Restarts, configuration and credential changes start when this feature first runs, because nothing recorded them before. The page marks where each source begins.

## Storage

Events live in `timeline.json` beside the analytics state, with `timeline-run.json` for the sign of life. ClickHouse is not needed to read or add events, only to detect incidents. Incidents stay after the raw requests they came from expire. There is no expiry: CPA keeps the newest 20,000 recorded events and up to 5,000 added by hand.

Credential names and IDs are stored only when `analytics.privacy.store-credential-id` is on.
