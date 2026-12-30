# Changelog

## [3.1.1](https://github.com/rknightion/sf2loki/compare/v3.1.0...v3.1.1) (2026-12-29)


### Documentation

* link the first Salesforce-to-Loki deployment ([#904](https://github.com/rknightion/sf2loki/issues/904)) ([bc641f6](https://github.com/rknightion/sf2loki/commit/bc641f66b607322a74335289dfaebff2ab3bc370))
* repair the Docker Compose section link ([#906](https://github.com/rknightion/sf2loki/issues/906)) ([0332e8b](https://github.com/rknightion/sf2loki/commit/0332e8bc1c44bbbac3f1b4a4951a17a930d23a11))

## [3.1.0](https://github.com/rknightion/sf2loki/compare/v3.0.2...v3.1.0) (2026-12-26)


### Features

* link the five dashboards and explain panel measurements ([#883](https://github.com/rknightion/sf2loki/issues/883)) ([bc55d20](https://github.com/rknightion/sf2loki/commit/bc55d20ca50ba276626125c922367670934a7625))


### Bug Fixes

* **doctor:** check file checkpoint commit-lock write access ([#889](https://github.com/rknightion/sf2loki/issues/889)) ([e5b1944](https://github.com/rknightion/sf2loki/commit/e5b194405112d9b91928c6acf73933ed6163b4b8))
* **helm:** validate Helm chart against declared Kubernetes 1.21.0 floor as well as 1.29.0 ([#890](https://github.com/rknightion/sf2loki/issues/890)) ([3d43adf](https://github.com/rknightion/sf2loki/commit/3d43adf63fe946d7459d9795444604ebc9c4f01f))
* include the locked storage and orchestration SDKs in the image ([#875](https://github.com/rknightion/sf2loki/issues/875)) ([c841aaf](https://github.com/rknightion/sf2loki/commit/c841aaf3916c5e4291e74feff35b7a98101200d7))
* move durable checkpoint I/O off the event loop ([#876](https://github.com/rknightion/sf2loki/issues/876)) ([c4407d3](https://github.com/rknightion/sf2loki/commit/c4407d3a6e90fb943736f115e201220e24255fe4))
* serialise file checkpoint publication across writers ([#881](https://github.com/rknightion/sf2loki/issues/881)) ([cc27f12](https://github.com/rknightion/sf2loki/commit/cc27f121da5641e88ce1386008ab6d7c7dedf356))


### Documentation

* refresh documentation for changes since 65e541bf8fcc ([#891](https://github.com/rknightion/sf2loki/issues/891)) ([60ef798](https://github.com/rknightion/sf2loki/commit/60ef79835c41cc35a94d98f1d423ba1bd2868bde))
* refresh documentation for changes since 8e72d8214c4d ([#886](https://github.com/rknightion/sf2loki/issues/886)) ([65e541b](https://github.com/rknightion/sf2loki/commit/65e541bf8fcc3f624071c7c86d6ae2d2f3d4589c))
* refresh documentation for changes since b881e4beb37f ([#880](https://github.com/rknightion/sf2loki/issues/880)) ([8e72d82](https://github.com/rknightion/sf2loki/commit/8e72d8214c4d52d4a4f83b655e03eab30f23a7db))
* refresh documentation for changes since v3.0.1 ([#871](https://github.com/rknightion/sf2loki/issues/871)) ([b881e4b](https://github.com/rknightion/sf2loki/commit/b881e4beb37fb6b192054197dfda5b0060c3fb54))

## [3.0.2](https://github.com/rknightion/sf2loki/compare/v3.0.1...v3.0.2) (2026-12-24)


### Bug Fixes

* **backfill:** catch and sanitise authentication errors during listing and download ([#867](https://github.com/rknightion/sf2loki/issues/867)) ([0fa9cfc](https://github.com/rknightion/sf2loki/commit/0fa9cfce34f9fdbe90b27ab039b118ade9e78c6b))
* **doctor:** verify both create and update dry-run permissions for Kubernetes probes ([#868](https://github.com/rknightion/sf2loki/issues/868)) ([516ea1c](https://github.com/rknightion/sf2loki/commit/516ea1ca56054a229804659870175b44803f8f31))

## [3.0.1](https://github.com/rknightion/sf2loki/compare/v3.0.0...v3.0.1) (2026-12-23)


### Bug Fixes

* **backfill:** report discovery failures and partial progress ([#860](https://github.com/rknightion/sf2loki/issues/860)) ([3de0d96](https://github.com/rknightion/sf2loki/commit/3de0d96edda51cd72add38bcb53a02861e64b55e))
* **doctor:** skip EventLogFile probe when disabled ([#857](https://github.com/rknightion/sf2loki/issues/857)) ([cd1616c](https://github.com/rknightion/sf2loki/commit/cd1616c65d5e147ddb873be5f07d80bd1dfe197f))
* **eventlogfile:** share row shaping and read naive dates as UTC ([#844](https://github.com/rknightion/sf2loki/issues/844)) ([62d20d0](https://github.com/rknightion/sf2loki/commit/62d20d0875cf68511f7b5f9cf6257be2f64f76b9))
* **k8s:** keep client configuration private ([#847](https://github.com/rknightion/sf2loki/issues/847)) ([1b4914e](https://github.com/rknightion/sf2loki/commit/1b4914e41fd6743cd81c2be0b31223c9aff092de))
* **pubsub:** reject malformed and empty replay checkpoints ([#859](https://github.com/rknightion/sf2loki/issues/859)) ([a90dbe2](https://github.com/rknightion/sf2loki/commit/a90dbe2d56c09ea51b44aec67c6cf2615b4cc9d4))
* **sources:** default offset-free watermark gauges to UTC ([#858](https://github.com/rknightion/sf2loki/issues/858)) ([9620788](https://github.com/rknightion/sf2loki/commit/96207889b17f5b5bf60d62a8eefdb1889675af85))
* **sources:** reset checkpoint suppression when a key is absent ([#856](https://github.com/rknightion/sf2loki/issues/856)) ([666f8cf](https://github.com/rknightion/sf2loki/commit/666f8cff95c3826afeb3fc0878595710dcdb7d17))


### Code Refactoring

* **pubsub:** share topic retry state ([#853](https://github.com/rknightion/sf2loki/issues/853)) ([e53918c](https://github.com/rknightion/sf2loki/commit/e53918cc645a006ae43e350d8f1dc6bd5115a370))
* **salesforce:** share the single GET token refresh ([#842](https://github.com/rknightion/sf2loki/issues/842)) ([ace50b3](https://github.com/rknightion/sf2loki/commit/ace50b3d3c64ffb0640bd5d42afaafc87a1d5c6b))
* **sources:** own checkpoint metrics in each source ([#852](https://github.com/rknightion/sf2loki/issues/852)) ([ce6aa6a](https://github.com/rknightion/sf2loki/commit/ce6aa6a0f6d1de655e48236520efb86c4eaa99e5))
* **sources:** share polling failure streaks ([#845](https://github.com/rknightion/sf2loki/issues/845)) ([86f5d9e](https://github.com/rknightion/sf2loki/commit/86f5d9e062a7ce1dcdfe07d2afef0038c7a55445))
* **state:** share checkpoint codecs and transient retries ([#848](https://github.com/rknightion/sf2loki/issues/848)) ([e8fa257](https://github.com/rknightion/sf2loki/commit/e8fa25705f113cdeda9715a438a15000f921ad04))
* **state:** share the S3 and GCS checkpoint lifecycle ([#851](https://github.com/rknightion/sf2loki/issues/851)) ([f905898](https://github.com/rknightion/sf2loki/commit/f905898a09e98995a75dec75e94b0a5093e8b516))


### Documentation

* **metrics:** clarify when a checkpoint error counts again ([#861](https://github.com/rknightion/sf2loki/issues/861)) ([75ee2ed](https://github.com/rknightion/sf2loki/commit/75ee2ed32f5d751bf2e389ed9322b0255dfe484e))
* refresh documentation for changes since 0ce6aa7d022a ([#863](https://github.com/rknightion/sf2loki/issues/863)) ([bb48499](https://github.com/rknightion/sf2loki/commit/bb484995bf8275f9615ed5628d91938e60268f4a))
* refresh documentation for changes since 169d0341f135 ([#855](https://github.com/rknightion/sf2loki/issues/855)) ([0ce6aa7](https://github.com/rknightion/sf2loki/commit/0ce6aa7d022a688d780ee0e397d1ef609aa3a7c4))
* refresh documentation for changes since 8e6dc584c692 ([#850](https://github.com/rknightion/sf2loki/issues/850)) ([169d034](https://github.com/rknightion/sf2loki/commit/169d0341f13510c32bd60be0e186156333821bf1))
* refresh documentation for changes since v3.0.0 ([#846](https://github.com/rknightion/sf2loki/issues/846)) ([8e6dc58](https://github.com/rknightion/sf2loki/commit/8e6dc584c69256502c985c638b015343575b3b6f))

## [3.0.0](https://github.com/rknightion/sf2loki/compare/v2.2.1...v3.0.0) (2026-12-23)


### ⚠ BREAKING CHANGES

* move the collector metrics to the shared exporter names ([#820](https://github.com/rknightion/sf2loki/issues/820))

### Features

* move the collector metrics to the shared exporter names ([#820](https://github.com/rknightion/sf2loki/issues/820)) ([b1926cd](https://github.com/rknightion/sf2loki/commit/b1926cd1add51b47b7e2c76ca8e3dff432872ced))


### Bug Fixes

* count unreadable checkpoints as load errors, not SOQL poll errors ([#836](https://github.com/rknightion/sf2loki/issues/836)) ([0761d50](https://github.com/rknightion/sf2loki/commit/0761d506a7a1aa20bb9f01b6b455c5aa8172ab30))
* settle eight faults in leases, retries, doctor and polling ([#834](https://github.com/rknightion/sf2loki/issues/834)) ([49942d1](https://github.com/rknightion/sf2loki/commit/49942d11a276950f49fb4d8488cebabece57ef90))


### Code Refactoring

* share small helpers, drop unused code and simplify backfill ([#833](https://github.com/rknightion/sf2loki/issues/833)) ([0a4026e](https://github.com/rknightion/sf2loki/commit/0a4026edbb518e5b7d0643ca375173fb4eb4c283))


### Documentation

* give every published page a kind and a reader ([#830](https://github.com/rknightion/sf2loki/issues/830)) ([47eb3f9](https://github.com/rknightion/sf2loki/commit/47eb3f9bce3dac2d48cf2b2d35462702ae720922))
* refresh documentation for changes since 518ab100804a ([#839](https://github.com/rknightion/sf2loki/issues/839)) ([653daf3](https://github.com/rknightion/sf2loki/commit/653daf3067f590e3f00e100c4ea32744b1a528a4))
* refresh documentation for changes since f81732f3e16d ([#835](https://github.com/rknightion/sf2loki/issues/835)) ([518ab10](https://github.com/rknightion/sf2loki/commit/518ab100804a0a0ee3c0a824c9750147d1e72d49))
* refresh documentation for changes since v2.2.1 ([#826](https://github.com/rknightion/sf2loki/issues/826)) ([f81732f](https://github.com/rknightion/sf2loki/commit/f81732f3e16d94a923790fe052236020cdf3a77a))

## [2.2.1](https://github.com/rknightion/sf2loki/compare/v2.2.0...v2.2.1) (2026-12-21)


### Bug Fixes

* **salesforce:** validate response values before building request URLs ([#804](https://github.com/rknightion/sf2loki/issues/804)) ([e9d0bb4](https://github.com/rknightion/sf2loki/commit/e9d0bb47effd072d9728d5e540c4ef9298e439cf))


### Documentation

* optimise README and visuals for GitHub discoverability ([#786](https://github.com/rknightion/sf2loki/issues/786)) ([620eb13](https://github.com/rknightion/sf2loki/commit/620eb13200e84e1f9202019e6b25d6b603106441))

## [2.2.0](https://github.com/rknightion/sf2loki/compare/v2.1.0...v2.2.0) (2026-12-17)


### Features

* **state:** restore batched ConfigMap checkpoint store ([#770](https://github.com/rknightion/sf2loki/issues/770)) ([7ac8429](https://github.com/rknightion/sf2loki/commit/7ac84296c80eacf6e85861abb6cb4807da1cc8f2))


### Bug Fixes

* **docker:** upgrade shadow packages in runtime image ([#771](https://github.com/rknightion/sf2loki/issues/771)) ([45811b0](https://github.com/rknightion/sf2loki/commit/45811b0163ee055d745d98fb9e3d20b95a78d874))


### Documentation

* keep project-specific checks and remove repeated instructions ([#752](https://github.com/rknightion/sf2loki/issues/752)) ([cab89fa](https://github.com/rknightion/sf2loki/commit/cab89fa3ed3fc9eacab4a5f1abf7552780b88a89))

## [2.1.0](https://github.com/rknightion/sf2loki/compare/v2.0.0...v2.1.0) (2026-12-09)


### Features

* **eventlog_objects:** support explicit field selection, null stripping, and custom level mapping ([#700](https://github.com/rknightion/sf2loki/issues/700)) ([291cdfc](https://github.com/rknightion/sf2loki/commit/291cdfcc27b5a33aa7ccbda37e70cea2b04f023b))
* **pubsub:** add optional omit_nulls and level_field parity with eventlog_objects ([#717](https://github.com/rknightion/sf2loki/issues/717)) ([e249796](https://github.com/rknightion/sf2loki/commit/e24979648b1d69efe6d7260c492e4fe8f204c8a9))
* **pubsub:** add per-topic expired_replay_fallback config ([#706](https://github.com/rknightion/sf2loki/issues/706)) ([032563f](https://github.com/rknightion/sf2loki/commit/032563f1befebb298cb3503bbd1172fcc173b0ce))


### Bug Fixes

* **configdoc:** keep Helm values on schema defaults, quote dict keys, and escape Markdown pipes ([#714](https://github.com/rknightion/sf2loki/issues/714)) ([5153fa4](https://github.com/rknightion/sf2loki/commit/5153fa4fc2366969a781d99da5b299211393e00a))
* **deps:** update dependency ty to v1.3.0 ([#684](https://github.com/rknightion/sf2loki/issues/684)) ([ab6532f](https://github.com/rknightion/sf2loki/commit/ab6532fe4856127f2427a4d1784bce7c5ee8af00))
* **obs:** group api-integration limits panels by org and fix stale metrics comment ([#712](https://github.com/rknightion/sf2loki/issues/712)) ([029be3a](https://github.com/rknightion/sf2loki/commit/029be3a527d48ae60827be80aa38ca31b681af9f))
* **obs:** group Grafana alerts by org/deployment/limit, alert poller failures, and emit org on pipeline metrics ([#702](https://github.com/rknightion/sf2loki/issues/702)) ([bc4721a](https://github.com/rknightion/sf2loki/commit/bc4721a3a61ff357fea2504f98dbf89fea3ef960))
* **obs:** parse JSON last_ts for eventlog_objects watermark metric ([#699](https://github.com/rknightion/sf2loki/issues/699)) ([e50a681](https://github.com/rknightion/sf2loki/commit/e50a681885d00c01e1a2b0ebc14e42e448c3e9ce))
* **pubsub:** classify delivery-limit errors, alert dead topics, and enable limits polling with Pub/Sub ([#705](https://github.com/rknightion/sf2loki/issues/705)) ([64bfdf9](https://github.com/rknightion/sf2loki/commit/64bfdf9319f3ca041f2ba3127ea179da1adfee25))
* **pubsub:** resolve pubsub.sample by glob specificity across runtime and config validation ([#716](https://github.com/rknightion/sf2loki/issues/716)) ([807b3c5](https://github.com/rknightion/sf2loki/commit/807b3c5fb01a0828ceb0d8fce8a3eff757160dd2))


### Documentation

* **presets:** add validated Nebula Logger preset and ingestion guide ([#703](https://github.com/rknightion/sf2loki/issues/703)) ([faef280](https://github.com/rknightion/sf2loki/commit/faef28099956b1d816c12e0dace906194360a6fd))

## [2.0.0](https://github.com/rknightion/sf2loki/compare/v1.1.0...v2.0.0) (2026-12-06)


### ⚠ BREAKING CHANGES

* **shaping:** bound promoted EventLogFile label values ([#609](https://github.com/rknightion/sf2loki/issues/609))
* **metrics:** attribute Loki entry drops by source and type ([#615](https://github.com/rknightion/sf2loki/issues/615))
* **ha:** verify Kubernetes Lease epochs before promotion ([#608](https://github.com/rknightion/sf2loki/issues/608))
* **compose:** harden the standalone container defaults ([#597](https://github.com/rknightion/sf2loki/issues/597))
* **helm:** mount the API token only when the pod needs it ([#596](https://github.com/rknightion/sf2loki/issues/596))
* **auth:** bound token refresh skew for short TTLs ([#587](https://github.com/rknightion/sf2loki/issues/587))
* **config:** keep multi-org identity labels per org ([#584](https://github.com/rknightion/sf2loki/issues/584))
* **sources:** reject overlapping discovery wildcards ([#554](https://github.com/rknightion/sf2loki/issues/554))
* **metrics:** separate bulk and realtime ingest lag ([#583](https://github.com/rknightion/sf2loki/issues/583))
* **grafana:** cover event log file delivery lag in rules ([#561](https://github.com/rknightion/sf2loki/issues/561))
* **helm:** guard unsafe security context overrides ([#540](https://github.com/rknightion/sf2loki/issues/540))
* **polling:** wait for soql rows to become visible ([#539](https://github.com/rknightion/sf2loki/issues/539))
* **state:** refuse state commands while ha can hold leadership ([#538](https://github.com/rknightion/sf2loki/issues/538))
* **helm:** require a dedicated account for lease rbac ([#507](https://github.com/rknightion/sf2loki/issues/507))

### Features

* **archive:** retain daemon events in S3 Object Lock ([#636](https://github.com/rknightion/sf2loki/issues/636)) ([7f4ae0a](https://github.com/rknightion/sf2loki/commit/7f4ae0a471ac84ebc59e22bac3414fef7285b2bc))
* **backfill:** preview a historical run without writing state ([#611](https://github.com/rknightion/sf2loki/issues/611)) ([6e85791](https://github.com/rknightion/sf2loki/commit/6e85791defe28ff5942c20421a620a6acb1d34d2))
* **compose:** harden the standalone container defaults ([#597](https://github.com/rknightion/sf2loki/issues/597)) ([6e26c65](https://github.com/rknightion/sf2loki/commit/6e26c6551d0e2f4703990cc8c16bda7fe2c0fb7d))
* **doctor:** preflight every configured org ([#617](https://github.com/rknightion/sf2loki/issues/617)) ([4d44604](https://github.com/rknightion/sf2loki/commit/4d4460453b34b7795d725872ca8d83f3d9209818))
* **eventlogfile:** log excluded types once per type ([ed6cb1b](https://github.com/rknightion/sf2loki/commit/ed6cb1b97e63833be8ac3b42734306f932a1daaa))
* **grafana:** alert on a held managed subscription cursor ([#661](https://github.com/rknightion/sf2loki/issues/661)) ([87cdb02](https://github.com/rknightion/sf2loki/commit/87cdb0249c44bc202ddb89ff3f110ec1ea27befd))
* **ha:** coordinate active-passive replicas with object leases ([#625](https://github.com/rknightion/sf2loki/issues/625)) ([9d1314b](https://github.com/rknightion/sf2loki/commit/9d1314b235da8cc9a9d3acf0c4b1403d150a7b18))
* **health:** expose a bounded local runtime status snapshot ([#628](https://github.com/rknightion/sf2loki/issues/628)) ([0554c92](https://github.com/rknightion/sf2loki/commit/0554c922ad246368ee73d8ffaaf33746ce1ba971))
* **loki:** capture and replay permanently dropped entries ([#634](https://github.com/rknightion/sf2loki/issues/634)) ([4ae39f2](https://github.com/rknightion/sf2loki/commit/4ae39f20c6eb2f174459e93b75720baa74dff62f))
* **loki:** isolate per-org destinations and credentials ([#629](https://github.com/rknightion/sf2loki/issues/629)) ([c302c89](https://github.com/rknightion/sf2loki/commit/c302c89151d90cef35be41e1b45db9e78d4cd9dc))
* **pubsub:** opt-in managed subscriptions that commit only delivered records ([#646](https://github.com/rknightion/sf2loki/issues/646)) ([efa780c](https://github.com/rknightion/sf2loki/commit/efa780c6834501d2c2cc97f93eb226a0dcb99264))
* **state:** add an Azure Blob checkpoint backend ([#619](https://github.com/rknightion/sf2loki/issues/619)) ([c7f50bd](https://github.com/rknightion/sf2loki/commit/c7f50bd601f99853a38649bcd62b02fef737e613))
* **state:** support offline checkpoint export and import ([#613](https://github.com/rknightion/sf2loki/issues/613)) ([609c94d](https://github.com/rknightion/sf2loki/commit/609c94d0b9c7702cafd3557346f9c88e5f428a91))
* **telemetry:** export optional payload-free stage traces ([#622](https://github.com/rknightion/sf2loki/issues/622)) ([750c141](https://github.com/rknightion/sf2loki/commit/750c1414b554e039aa90ae89f4e905c8de039ea6))


### Bug Fixes

* **activity:** discover visible reports and dashboards ([#502](https://github.com/rknightion/sf2loki/issues/502)) ([15bc41a](https://github.com/rknightion/sf2loki/commit/15bc41abd93c12b137a4054583735e113ea831da))
* **apexlog:** retry and defer failed body downloads ([#506](https://github.com/rknightion/sf2loki/issues/506)) ([b7921fe](https://github.com/rknightion/sf2loki/commit/b7921fe133f1c72bdf67870e603ac6d5f3b79d32))
* **apexlog:** validate cursor identifiers before polling ([#568](https://github.com/rknightion/sf2loki/issues/568)) ([653c039](https://github.com/rknightion/sf2loki/commit/653c0391aec18b0c4585c66f8c3ed8d580641d6d))
* **auth:** bound token refresh skew for short TTLs ([#587](https://github.com/rknightion/sf2loki/issues/587)) ([5640496](https://github.com/rknightion/sf2loki/commit/5640496592c70dcf4310f7b81fe1148fb85304c3))
* **auth:** keep a replacement token on a stale rejection ([#522](https://github.com/rknightion/sf2loki/issues/522)) ([2f71870](https://github.com/rknightion/sf2loki/commit/2f718700dcad6d5dd31dfa0c52a614eac19de422))
* **auth:** refresh a rejected userinfo session ([#560](https://github.com/rknightion/sf2loki/issues/560)) ([1869d2f](https://github.com/rknightion/sf2loki/commit/1869d2f8faca05985a5e5b83a34c98a6ebe7fb3b))
* **backfill:** bound the download window and stream batches ([#582](https://github.com/rknightion/sf2loki/issues/582)) ([bd3d7fa](https://github.com/rknightion/sf2loki/commit/bd3d7fa25b418fd0a4afff4bb11c60638e167fda))
* **backfill:** match the daemon stream identity ([#567](https://github.com/rknightion/sf2loki/issues/567)) ([95eb803](https://github.com/rknightion/sf2loki/commit/95eb80357cf746e0ff9cd44546ca7b603653ac67))
* **backfill:** report only acknowledged rows as pushed ([#632](https://github.com/rknightion/sf2loki/issues/632)) ([43f48d5](https://github.com/rknightion/sf2loki/commit/43f48d52c26e2997c669b7de8a83858a56ab1573))
* **backfill:** use the configured checkpoint backend ([#556](https://github.com/rknightion/sf2loki/issues/556)) ([5a65579](https://github.com/rknightion/sf2loki/commit/5a65579ccf5a4ab32dea8e4f002c245917d731a0))
* **backfill:** validate event types and resolve the wildcard ([#555](https://github.com/rknightion/sf2loki/issues/555)) ([40a03ee](https://github.com/rknightion/sf2loki/commit/40a03ee614b62c60e688d844538ee4ccaa693b1e))
* **cli:** report wiring errors as invalid configuration ([#521](https://github.com/rknightion/sf2loki/issues/521)) ([d1885b3](https://github.com/rknightion/sf2loki/commit/d1885b37118d934abe4b984de25bcb71783f76f3))
* **compose:** fit the shipped queues within the memory limit ([#557](https://github.com/rknightion/sf2loki/issues/557)) ([47a4d5a](https://github.com/rknightion/sf2loki/commit/47a4d5a07d9be1045be0f1b3acb6cefa25859532))
* **config:** fall back from blank inline secrets ([#523](https://github.com/rknightion/sf2loki/issues/523)) ([db13595](https://github.com/rknightion/sf2loki/commit/db13595c3b4d770119a0dbe6431844044b10ec35))
* **config:** keep multi-org identity labels per org ([#584](https://github.com/rknightion/sf2loki/issues/584)) ([1667840](https://github.com/rknightion/sf2loki/commit/166784052a6a1ae6a6667c3718fbd4f9f61c4687))
* **config:** render list defaults as empty with commented examples ([#654](https://github.com/rknightion/sf2loki/issues/654)) ([ef805c6](https://github.com/rknightion/sf2loki/commit/ef805c664440d0e02d143feba4bd90e63debe7cb))
* **coordinate:** stop renewing an expired unverifiable lease ([#504](https://github.com/rknightion/sf2loki/issues/504)) ([ba3dd92](https://github.com/rknightion/sf2loki/commit/ba3dd92cc46423612f068dc9dea0629da8f3b164))
* **diagnostics:** redact inline URL credentials ([#581](https://github.com/rknightion/sf2loki/issues/581)) ([ae2dafe](https://github.com/rknightion/sf2loki/commit/ae2dafef6888d09c6e673471131be7745f6b6d6a))
* **docker:** upgrade OpenSSL in the runtime image ([#461](https://github.com/rknightion/sf2loki/issues/461)) ([20d31f0](https://github.com/rknightion/sf2loki/commit/20d31f092dddff8f73862e1dcc8f948d43fabbd2))
* **doctor:** check access to the configured state files ([#520](https://github.com/rknightion/sf2loki/issues/520)) ([9f971f0](https://github.com/rknightion/sf2loki/commit/9f971f0488544b86488168dd99c6155c56662077))
* **doctor:** exercise loki structured metadata support ([#559](https://github.com/rknightion/sf2loki/issues/559)) ([48933a5](https://github.com/rknightion/sf2loki/commit/48933a5680a0f86ada0c4d703003da80e3f1df21))
* **doctor:** fail when the pubsub topic denies subscription ([#558](https://github.com/rknightion/sf2loki/issues/558)) ([6c7b19d](https://github.com/rknightion/sf2loki/commit/6c7b19ddd250b1895e2b120d9bc57c7be2297bfc))
* **doctor:** warn when wildcard discovers no event log files ([#484](https://github.com/rknightion/sf2loki/issues/484)) ([6d508c6](https://github.com/rknightion/sf2loki/commit/6d508c6f7887ba012ac7edc567c3105bd350228f))
* **egress:** resume every paused lane at UTC rollover ([#491](https://github.com/rknightion/sf2loki/issues/491)) ([18db99e](https://github.com/rknightion/sf2loki/commit/18db99eee6a13711b354a8dd5c98ced1d097213b))
* **eventlog:** deduplicate stored RTEM by event identifier ([#501](https://github.com/rknightion/sf2loki/issues/501)) ([6b6c770](https://github.com/rknightion/sf2loki/commit/6b6c770d92d3f6ea7a1834a5584359fb5bb769ea))
* **eventlogfile:** finish teardown when the consumer closes ([#552](https://github.com/rknightion/sf2loki/issues/552)) ([8c6c092](https://github.com/rknightion/sf2loki/commit/8c6c092c24ef5dd6390e33768bfb138fd58d8f63))
* **eventlogfile:** recover from malformed checkpoints ([#536](https://github.com/rknightion/sf2loki/issues/536)) ([f59f033](https://github.com/rknightion/sf2loki/commit/f59f0334e4ebf13935eab377f2e6ad31f9a31ef3))
* **eventlogfile:** skip the cycle when discovery is throttled ([#492](https://github.com/rknightion/sf2loki/issues/492)) ([8c29d77](https://github.com/rknightion/sf2loki/commit/8c29d778dae762925c4c5e62736448ca4b4ab1b0))
* **grafana:** alert when connector health telemetry is absent ([#598](https://github.com/rknightion/sf2loki/issues/598)) ([baab4a2](https://github.com/rknightion/sf2loki/commit/baab4a2653f12aecdb47264ec914b51e9f1e7ae7))
* **grafana:** cover event log file delivery lag in rules ([#561](https://github.com/rknightion/sf2loki/issues/561)) ([6af5293](https://github.com/rknightion/sf2loki/commit/6af5293d0484731d4def15c72f2f954bb926e426))
* **grafana:** evaluate alert rules on their threshold expressions ([#671](https://github.com/rknightion/sf2loki/issues/671)) ([546bd35](https://github.com/rknightion/sf2loki/commit/546bd355fc305bd8c06e7198e3389791d514db4a))
* **grafana:** unwrap callout duration from the time field ([#527](https://github.com/rknightion/sf2loki/issues/527)) ([a00d0c3](https://github.com/rknightion/sf2loki/commit/a00d0c3f6ab38067441514e86c2f1f96d4c74292))
* **ha:** demote a fenced leader to standby ([#566](https://github.com/rknightion/sf2loki/issues/566)) ([cc387a2](https://github.com/rknightion/sf2loki/commit/cc387a28647f7259f4a371822810adeb03225edf))
* **ha:** honour the last durable lease expiry ([#592](https://github.com/rknightion/sf2loki/issues/592)) ([875e0e4](https://github.com/rknightion/sf2loki/commit/875e0e453ef5efa3865eb20c29f3124d18fa45c2))
* **ha:** keep the file-lease epoch above the durable fence ([#553](https://github.com/rknightion/sf2loki/issues/553)) ([53b4b6a](https://github.com/rknightion/sf2loki/commit/53b4b6aed39ef5748c7136825f7c9407ad1ba425))
* **ha:** verify Kubernetes Lease epochs before promotion ([#608](https://github.com/rknightion/sf2loki/issues/608)) ([5c621cd](https://github.com/rknightion/sf2loki/commit/5c621cdbcd655aa38048f533afbbd77e63e3dd6b))
* **helm:** guard unsafe security context overrides ([#540](https://github.com/rknightion/sf2loki/issues/540)) ([62960e6](https://github.com/rknightion/sf2loki/commit/62960e6960d710afb6a24cf2ed814b5c0f2d5744))
* **helm:** mount the API token only when the pod needs it ([#596](https://github.com/rknightion/sf2loki/issues/596)) ([0243834](https://github.com/rknightion/sf2loki/commit/0243834bb85678cea1fc6320c46809a9ef435a98))
* **helm:** require a dedicated account for lease rbac ([#507](https://github.com/rknightion/sf2loki/issues/507)) ([c43e4f4](https://github.com/rknightion/sf2loki/commit/c43e4f49e1c16c281a9d10c625ce4573a3a401ec))
* **metadata:** use Salesforce field names and keep replay cursors ([#509](https://github.com/rknightion/sf2loki/issues/509)) ([c1239d2](https://github.com/rknightion/sf2loki/commit/c1239d2102467adaaa15a872664d83e7d7878324))
* **metrics:** attribute checkpoint watermarks to configured orgs ([#574](https://github.com/rknightion/sf2loki/issues/574)) ([6e10eae](https://github.com/rknightion/sf2loki/commit/6e10eaef9b4bbfb83001b05e6c72edff4b677e61))
* **metrics:** attribute Loki entry drops by source and type ([#615](https://github.com/rknightion/sf2loki/issues/615)) ([2da9c31](https://github.com/rknightion/sf2loki/commit/2da9c3175b762920c441da7d0ab09f068a709d7a))
* **metrics:** separate bulk and realtime ingest lag ([#583](https://github.com/rknightion/sf2loki/issues/583)) ([42b7d2a](https://github.com/rknightion/sf2loki/commit/42b7d2a39bece4a898691eb6e487fffb1a42e6cc))
* **pipeline:** hold checkpoints behind an abandoned batch ([#518](https://github.com/rknightion/sf2loki/issues/518)) ([b1e79ce](https://github.com/rknightion/sf2loki/commit/b1e79ced1711dbf2a42f007a03426abd8e3fea4a))
* **polling:** wait for soql rows to become visible ([#539](https://github.com/rknightion/sf2loki/issues/539)) ([f503c7c](https://github.com/rknightion/sf2loki/commit/f503c7c5d3d833c156a77979c7d40a343b933fa6))
* **pubsub:** discover RTEM EventStore twin topics ([#601](https://github.com/rknightion/sf2loki/issues/601)) ([ce0d29f](https://github.com/rknightion/sf2loki/commit/ce0d29fff211adf7446b6d5dbc7fdae3f47fcd86))
* **pubsub:** isolate bridge byte accounting per run ([#524](https://github.com/rknightion/sf2loki/issues/524)) ([9ce04c6](https://github.com/rknightion/sf2loki/commit/9ce04c6fdcf7bea3c56be0cd1b34e1dab6430997))
* **pubsub:** reconnect held managed cursors and ack keepalives in failed flushes ([#660](https://github.com/rknightion/sf2loki/issues/660)) ([fbe0508](https://github.com/rknightion/sf2loki/commit/fbe0508890fe92668e8a6ef5d8ad933eaa2e8af4))
* **pubsub:** stop idle receives before draining queued events ([#489](https://github.com/rknightion/sf2loki/issues/489)) ([6fd7b50](https://github.com/rknightion/sf2loki/commit/6fd7b50a37d4f87538863ca8f15549d80a15649c))
* **salesforce:** contain malformed SOQL responses ([#503](https://github.com/rknightion/sf2loki/issues/503)) ([270987c](https://github.com/rknightion/sf2loki/commit/270987c5659b678862adf27aa35342679a4e15c3))
* **shaping:** bound promoted EventLogFile label values ([#609](https://github.com/rknightion/sf2loki/issues/609)) ([b2ac2fd](https://github.com/rknightion/sf2loki/commit/b2ac2fd622048e99fa6b6257e1066ce66a16c0e2))
* **sinks:** log drops noted outside an active collection under managed commits ([#658](https://github.com/rknightion/sf2loki/issues/658)) ([e22c2ae](https://github.com/rknightion/sf2loki/commit/e22c2ae2b13524813fa73f651c9f1b56c14c28e5))
* **sources:** bound per-org identity recovery retries ([#573](https://github.com/rknightion/sf2loki/issues/573)) ([df555e5](https://github.com/rknightion/sf2loki/commit/df555e547458bb3d4238d367deaea531373358b6))
* **sources:** detect explicit cdc and object polling overlap ([#519](https://github.com/rknightion/sf2loki/issues/519)) ([1102bb5](https://github.com/rknightion/sf2loki/commit/1102bb589b33c71afde2bdc016672907e24da5d6))
* **sources:** reject overlapping discovery wildcards ([#554](https://github.com/rknightion/sf2loki/issues/554)) ([88cd15f](https://github.com/rknightion/sf2loki/commit/88cd15f8854cdfa9e7298318d6e48e25b33190b6))
* **state:** reconcile a lost checkpoint write acknowledgement ([#537](https://github.com/rknightion/sf2loki/issues/537)) ([2f511ea](https://github.com/rknightion/sf2loki/commit/2f511ea888a8d7712eba1fca9ab17290b1c51552))
* **state:** refuse state commands while ha can hold leadership ([#538](https://github.com/rknightion/sf2loki/issues/538)) ([c372e5b](https://github.com/rknightion/sf2loki/commit/c372e5bb3075e9c6f45901ffc92e2a54299e8f03))
* **state:** retry interrupted s3 checkpoint reads ([#505](https://github.com/rknightion/sf2loki/issues/505)) ([c479839](https://github.com/rknightion/sf2loki/commit/c479839a6931f29dd2a1784268a0d15aeb5633bc))
* **telemetry:** export the package version by default ([#490](https://github.com/rknightion/sf2loki/issues/490)) ([ffd6979](https://github.com/rknightion/sf2loki/commit/ffd69799197d286deec423ecebfb3ac02426551b))
* **telemetry:** omit service.version from the metrics OTLP resource ([#676](https://github.com/rknightion/sf2loki/issues/676)) ([f44312d](https://github.com/rknightion/sf2loki/commit/f44312d6d9ceddcb7bd531caea929a6c9075bd90))


### Documentation

* **cli:** document config helm-values, deadletter options and exit code 1 cases ([#665](https://github.com/rknightion/sf2loki/issues/665)) ([71d165d](https://github.com/rknightion/sf2loki/commit/71d165d72afab89ff614395c0615fd31b621af35))
* **cli:** put the doctor config flag before its subcommand ([#525](https://github.com/rknightion/sf2loki/issues/525)) ([63a458d](https://github.com/rknightion/sf2loki/commit/63a458dc1e8a81f3b2fd0adeead5bfff262941d9))
* correct --config placement and document state set values ([a9e9550](https://github.com/rknightion/sf2loki/commit/a9e9550796de43f7b15c5df129632e72a405967c))
* explain custom object and field history polling ([#480](https://github.com/rknightion/sf2loki/issues/480)) ([9b473e2](https://github.com/rknightion/sf2loki/commit/9b473e21c8c6cc5246f6a96db58c9edf91598f18))
* fix 2.0.0 deployment docs and audit full documentation set ([#678](https://github.com/rknightion/sf2loki/issues/678)) ([28020a9](https://github.com/rknightion/sf2loki/commit/28020a9379d79479bd93cf840b473370bf62aa26))
* **loop:** let the root validate live from a clean state ([#482](https://github.com/rknightion/sf2loki/issues/482)) ([4b9c76d](https://github.com/rknightion/sf2loki/commit/4b9c76dd5b140f233e0501e332014d5a0a71961d))
* **loop:** record the dev org features, auth and fixtures ([#468](https://github.com/rknightion/sf2loki/issues/468)) ([ff51fca](https://github.com/rknightion/sf2loki/commit/ff51fca34964b30a6a906bec00f27622783cca4a))
* **metrics:** query build version without promoting resource labels ([#605](https://github.com/rknightion/sf2loki/issues/605)) ([cf53e9b](https://github.com/rknightion/sf2loki/commit/cf53e9bdbf13e251ccb5ad30775ed97994c6c42b))
* record DEV event log intervals and CI budget ([#589](https://github.com/rknightion/sf2loki/issues/589)) ([8e7cd55](https://github.com/rknightion/sf2loki/commit/8e7cd55f35c115c2513b8cc362c95174e65ed10e))
* refresh the measured CI wait budget ([#630](https://github.com/rknightion/sf2loki/issues/630)) ([bee3bc0](https://github.com/rknightion/sf2loki/commit/bee3bc096971e7693b8de6744ab1295772f5fa99))
* remove extra.js that broke mermaid diagrams ([#500](https://github.com/rknightion/sf2loki/issues/500)) ([4ce5a1c](https://github.com/rknightion/sf2loki/commit/4ce5a1c5d915f1f601724c4894e38a63cad44318))

## [1.1.0](https://github.com/rknightion/sf2loki/compare/v1.0.0...v1.1.0) (2026-12-03)


### Features

* **chart:** add Artifact Hub metadata and point home at the docs site ([ac550b8](https://github.com/rknightion/sf2loki/commit/ac550b84b9008765d6a85642144341939b27605d))
* **docs:** take the fleet project icon for the site logo and favicon ([5b77603](https://github.com/rknightion/sf2loki/commit/5b7760343993ff0778b7a1d05829473f12eec8c1))
* **docs:** take the fleet-generated social card ([1bd7748](https://github.com/rknightion/sf2loki/commit/1bd7748b774ce90c8ac9b37ac31d0275ae0d13cd))
* mint release-please token from the OpenBao broker ([42599e5](https://github.com/rknightion/sf2loki/commit/42599e5e7d44b6fa690103cae2451a52d1ec4950))
* mint the docs-sync token from the OpenBao broker ([a8e766d](https://github.com/rknightion/sf2loki/commit/a8e766d07835c0ad887a3771acfe1ef65f437927))
* **tracker:** migrate from GitHub Issues to an in-repo Backlog.md board ([5f0bfeb](https://github.com/rknightion/sf2loki/commit/5f0bfebfc7da9bb1b948b4ac093513da211a08ba))


### Bug Fixes

* apply CodeRabbit auto-fixes ([063f66e](https://github.com/rknightion/sf2loki/commit/063f66e8171897e2904ee7a82321f4e150d737d3))
* author is Rob Knight, not Rob Knighton ([9884375](https://github.com/rknightion/sf2loki/commit/98843754299c3bca86af83f54aebe032f63b12c0))
* **auto-rc:** restore checks:read — reusable permissions validate at startup ([4345372](https://github.com/rknightion/sf2loki/commit/4345372bcc3444df2cb7f0de5507e0254a8c4925))
* **ci:** correct the kubeconform v0.6.7 sha256 pin ([79ff43b](https://github.com/rknightion/sf2loki/commit/79ff43bc8cdf85be6a16f7d56dacc610fc43b450))
* **deps:** clear seven open Dependabot advisories ([7b61661](https://github.com/rknightion/sf2loki/commit/7b616618f4720a3f9d6b0b6d13496b6e5b413053))
* **deps:** refresh Python certificate trust stores ([e68db68](https://github.com/rknightion/sf2loki/commit/e68db68b3893e49321b685bdbb5b3de1de836542))
* **docs:** stop advertising install routes that do not exist ([6345eeb](https://github.com/rknightion/sf2loki/commit/6345eebc593226cb141455394df5a0a5e58793dc))
* **docs:** the quickstart pointed at a PyPI package that does not exist ([5ed3b2e](https://github.com/rknightion/sf2loki/commit/5ed3b2ed38d157c678b7ca526dbcc7bc6c60ccc5))
* **helm:** chomp the permutations block scalar ([7cdf313](https://github.com/rknightion/sf2loki/commit/7cdf3137b502db8db827e1ed079146dd184b8044))
* **helm:** give kubeconform the CRD schemas for ExternalSecret + SecretStore ([93c3cd7](https://github.com/rknightion/sf2loki/commit/93c3cd76eb66bd1b55b44865ad43b9162c962d0e))
* **helm:** render externalSecrets data as [] rather than null ([f4099b0](https://github.com/rknightion/sf2loki/commit/f4099b0e424dcd2c708269f99e991ae7a261e40f))
* **helm:** restore the doubled braces in the CRD schema URL ([420e039](https://github.com/rknightion/sf2loki/commit/420e03927f76160a71aa6218d290ccb7f7961414))
* **image:** patch zlib1g and align security workflows ([ef06b2f](https://github.com/rknightion/sf2loki/commit/ef06b2fa13b9f1f7e4ce4059131e8b64d16d972a))
* **image:** require patched libzstd1 in the runtime ([#439](https://github.com/rknightion/sf2loki/issues/439)) ([6e54d0a](https://github.com/rknightion/sf2loki/commit/6e54d0aa7789ad75a8e084e900bd581754b4354f))
* pass the JWT role explicitly for docs-sync ([33a53e0](https://github.com/rknightion/sf2loki/commit/33a53e0070e43b26cadeabcee99e0e98a571428b))
* rename cloud environment setup script (SFL-0072) ([af998e1](https://github.com/rknightion/sf2loki/commit/af998e1c77b1c13fedad02d6ae034c8848c5cff0))


### Code Refactoring

* **ci:** align the publish workflow with the fleet convention ([22326a8](https://github.com/rknightion/sf2loki/commit/22326a83fb1e334cf74cd8c758d4f8af7e783182))


### Dependencies

* raise the minimum python to 3.15 ([#376](https://github.com/rknightion/sf2loki/issues/376)) ([d7f5f4b](https://github.com/rknightion/sf2loki/commit/d7f5f4b916375d4a96feea01ae712f3c0c9303da))


### Documentation

* add a "Why This Shipper" positioning page ([1d111d6](https://github.com/rknightion/sf2loki/commit/1d111d6d73004d9d1d1802aeb2cb5f75b3a5e954))
* add an FAQ ([52872f1](https://github.com/rknightion/sf2loki/commit/52872f171e6e375176eb095eb3a8802a41c3d1dc))
* adopt canonical routing and bounded root rescue ([18d3c45](https://github.com/rknightion/sf2loki/commit/18d3c45058c3a54dee240a74f636c9fad5b2dd5c))
* adopt the m7kni.io inverted docs model ([e55255a](https://github.com/rknightion/sf2loki/commit/e55255a34193cf6351a00adac4dd998e81df9a92))
* **agents:** drop stale history, cached facts and restated global rules ([e6ada91](https://github.com/rknightion/sf2loki/commit/e6ada91674ad75dccce69fccb61dea12abd2875f))
* **agents:** review fix sf2loki root AGENTS.md ([5557e3f](https://github.com/rknightion/sf2loki/commit/5557e3fc773d1867d1141d6cf8ea82ae175430fc))
* **agents:** review fix src/sf2loki/coordinate ([165492a](https://github.com/rknightion/sf2loki/commit/165492ad99df90778766d428d7496f3e19aba94c))
* **agents:** review fix src/sf2loki/sinks ([fd42959](https://github.com/rknightion/sf2loki/commit/fd429594ced688890cc4dbdabdf2f79bebb4ba03))
* **agents:** review fix src/sf2loki/sources ([736b693](https://github.com/rknightion/sf2loki/commit/736b6933081c0fce332ea0c09288acad8b069f31))
* **agents:** sf2loki root to AGENTS.md standard ([7c708aa](https://github.com/rknightion/sf2loki/commit/7c708aa6a1807fb57870b9bb69b97b5a1cccd603))
* **agents:** src/sf2loki/auth to AGENTS.md standard ([2ac5b40](https://github.com/rknightion/sf2loki/commit/2ac5b40c0f8e0e172a73515b4072dd41c263fe50))
* **agents:** src/sf2loki/coordinate to AGENTS.md standard ([7c50639](https://github.com/rknightion/sf2loki/commit/7c506396f681983efba90fc3422c49e8120b293e))
* **agents:** src/sf2loki/salesforce to AGENTS.md standard ([fd2d37e](https://github.com/rknightion/sf2loki/commit/fd2d37e48898952ff80f211e131347c19732a851))
* **agents:** src/sf2loki/sinks to AGENTS.md standard ([c9e1ae5](https://github.com/rknightion/sf2loki/commit/c9e1ae5d212bc2511016849ce6fdfc69add6c3e6))
* **agents:** src/sf2loki/sources to AGENTS.md standard ([4f64d1b](https://github.com/rknightion/sf2loki/commit/4f64d1bd7a3492f48b237ed597cfc12b954b787b))
* **agents:** src/sf2loki/state to AGENTS.md standard ([c230d03](https://github.com/rknightion/sf2loki/commit/c230d038d330a00936011aae5442d6c3bb710703))
* align recovery contracts and compaction evidence ([efc1639](https://github.com/rknightion/sf2loki/commit/efc16396e174d9204f9e0af826a7f095f9ef1be2))
* **backlog:** sync fan-out protocol — CodeRabbit review gate ([cf620f4](https://github.com/rknightion/sf2loki/commit/cf620f44bfee20065a5064fc0faeec0c663bbad9))
* **backlog:** sync fan-out protocol — success criteria vs write authority ([6233b0d](https://github.com/rknightion/sf2loki/commit/6233b0dd317691ad9d72b2386241d8d91527a4c9))
* drop unused CDN scripts and the dead sitemap priority ([3f40fa0](https://github.com/rknightion/sf2loki/commit/3f40fa0fbeed6d1163f41cf6b301e49e7aed2346))
* improve search result descriptions ([64f03c4](https://github.com/rknightion/sf2loki/commit/64f03c4d71e29538382cbe2d490d4ffb927f02b7))
* opt in to public Backlog pages ([07001dd](https://github.com/rknightion/sf2loki/commit/07001dd63507a885b0b466f9f49ce617c71e6904))
* publish canonical agent documents ([ab78cb0](https://github.com/rknightion/sf2loki/commit/ab78cb05febeb3bb65ea287f90b65c157e1af2b6))
* publish canonical agent documents ([f74ece8](https://github.com/rknightion/sf2loki/commit/f74ece89b295aebab42f278657838b5a5964f914))
* publish canonical agent documents ([49d2833](https://github.com/rknightion/sf2loki/commit/49d28337decf1b818b64069d1eb01120b01f4936))
* publish canonical agent documents ([d16cce4](https://github.com/rknightion/sf2loki/commit/d16cce4840eb965c2466f6f2b210051ada1ef6cb))
* publish canonical agent documents ([cbe6b82](https://github.com/rknightion/sf2loki/commit/cbe6b821dd47171fbf60612963fd37b5fcdb669f))
* publish canonical agent documents ([b389a3f](https://github.com/rknightion/sf2loki/commit/b389a3faf9c474eb79a7b90dec40281eb24073b9))
* publish canonical agent documents ([e5cc2af](https://github.com/rknightion/sf2loki/commit/e5cc2afbcdc44ab663cceca3268685ce06d7da6b))
* publish canonical agent documents ([2d61ad9](https://github.com/rknightion/sf2loki/commit/2d61ad9909a21b1b11037ed2b2342989dd1b1518))
* publish canonical agent documents ([c3b9a19](https://github.com/rknightion/sf2loki/commit/c3b9a19e60483511ff4e781a9959d4eeba6bf2f0))
* publish canonical agent documents ([25301f5](https://github.com/rknightion/sf2loki/commit/25301f579678eabe2492f0b1807abca5c2f4282e))
* publish canonical agent documents ([8740c15](https://github.com/rknightion/sf2loki/commit/8740c15e2e4e2fb32547d65fcff4a8e4751062d9))
* publish canonical agent documents ([869f0e7](https://github.com/rknightion/sf2loki/commit/869f0e71f63c1cccd1c7abaffb336d268f2387bc))
* publish canonical agent documents ([37e1aaa](https://github.com/rknightion/sf2loki/commit/37e1aaa320b47e8369ee0977fa3582094f987a3b))
* publish canonical agent documents ([48726d2](https://github.com/rknightion/sf2loki/commit/48726d2ad337865b584e7c43ed321bf4513ac72d))
* publish canonical agent documents ([a0fc783](https://github.com/rknightion/sf2loki/commit/a0fc783d3063580c982f8c722e35327321c0b5c5))
* publish canonical agent documents ([3f7e8df](https://github.com/rknightion/sf2loki/commit/3f7e8df54e2082614932f2a4372b03c8593aed42))
* publish canonical agent documents ([705c27b](https://github.com/rknightion/sf2loki/commit/705c27bc7a9728e5a1a416dd1607b2a37feece65))
* publish canonical agent documents ([4e2e8cb](https://github.com/rknightion/sf2loki/commit/4e2e8cbc2209c889fcd3d2aebebd54240a5a4bd4))
* publish canonical agent documents ([28fa09d](https://github.com/rknightion/sf2loki/commit/28fa09d1e8b53d8f11faa986063ae2da31737e17))
* publish canonical agent documents ([2f3a5f1](https://github.com/rknightion/sf2loki/commit/2f3a5f110ff78ed03188501d700ce27d29690a1a))
* publish canonical agent documents ([577d101](https://github.com/rknightion/sf2loki/commit/577d101bd97be03d248cf9468a19394a12d442b0))
* publish canonical agent documents ([8cc87d2](https://github.com/rknightion/sf2loki/commit/8cc87d2e824f7702099369f74d8ba1000c900c88))
* publish canonical agent documents ([6dcb77d](https://github.com/rknightion/sf2loki/commit/6dcb77dfdcef686fc6f40065e9cd63061f8181d9))
* publish canonical agent documents ([b997ab4](https://github.com/rknightion/sf2loki/commit/b997ab47403a862cbec148ed352aa59a2409f16f))
* publish canonical agent documents ([b890c5e](https://github.com/rknightion/sf2loki/commit/b890c5e35e0b4bc65d5487d11edde60e77e65646))
* publish canonical agent documents ([a7c3fb4](https://github.com/rknightion/sf2loki/commit/a7c3fb4c4a5ded4c462c15c747f9adbfb283c460))
* publish canonical agent documents ([2e5ba2a](https://github.com/rknightion/sf2loki/commit/2e5ba2a06f98758caeeae62e084a2b0426762c08))
* publish canonical agent documents ([f4dcb5e](https://github.com/rknightion/sf2loki/commit/f4dcb5e60a73df57823ea9b8b01833b27e75f49e))
* publish canonical agent documents ([d72c9ad](https://github.com/rknightion/sf2loki/commit/d72c9ada5ea9ae00fc4d290d0d1b579812d95aeb))
* publish canonical agent documents ([66c2023](https://github.com/rknightion/sf2loki/commit/66c202303132ada80ab694d0aa89d2c9535a83a7))
* publish canonical agent documents ([f4de6b6](https://github.com/rknightion/sf2loki/commit/f4de6b652b29e8827ec62a731afe8de8302d0422))
* publish canonical agent documents ([ecb0213](https://github.com/rknightion/sf2loki/commit/ecb0213524e9876f088b83ba30279ac1cd5af887))
* publish canonical agent documents ([457fca6](https://github.com/rknightion/sf2loki/commit/457fca6e0d72dfad2b3efbc60f3e7244ef43c24f))
* publish canonical agent documents ([aa8cc6b](https://github.com/rknightion/sf2loki/commit/aa8cc6bd56bbdb6abab43f12b37a8eb8e887f43c))
* publish canonical agent documents ([f22cf95](https://github.com/rknightion/sf2loki/commit/f22cf955fbf4fad5267013f84243fc782314ba52))
* publish canonical agent documents ([b212e35](https://github.com/rknightion/sf2loki/commit/b212e350f127c428325c1294b9ecaa543bf783fb))
* publish canonical agent documents ([ebe90bb](https://github.com/rknightion/sf2loki/commit/ebe90bb2a87973d192bf3b1e441a235027c207f4))
* publish canonical agent documents ([c379515](https://github.com/rknightion/sf2loki/commit/c379515a6b53d173895a2d5ec94b1e6fbd464e41))
* publish canonical agent documents ([e6a1917](https://github.com/rknightion/sf2loki/commit/e6a1917bb74abd955a4fd72e6b2bf876cb88b24b))
* publish canonical agent documents ([05a6cc6](https://github.com/rknightion/sf2loki/commit/05a6cc612fad9334e5956027d6726b4a11b947b0))
* publish canonical agent documents ([b7428a2](https://github.com/rknightion/sf2loki/commit/b7428a20bff3180f9d1df54dacb9cfbc6d0c49ba))
* publish canonical agent documents ([9803be0](https://github.com/rknightion/sf2loki/commit/9803be0064825d80caca48c89f6d170f7c8105a0))
* publish canonical agent documents ([1f46c89](https://github.com/rknightion/sf2loki/commit/1f46c89e9ffc8b7376532524ab8475b888599778))
* publish canonical agent documents ([df2df54](https://github.com/rknightion/sf2loki/commit/df2df54be064408ee50158b23f0a1689fa9f708a))
* publish canonical agent documents ([cc5f66b](https://github.com/rknightion/sf2loki/commit/cc5f66bda891b05e5dd6419856ce86776a92615c))
* put a copy-paste quickstart on the landing page ([e4d6f13](https://github.com/rknightion/sf2loki/commit/e4d6f133a83997c0fd03e363c4dcc92dc8845a4f))
* re-import fan-out protocol (context-cost rules) ([1bddfd1](https://github.com/rknightion/sf2loki/commit/1bddfd144b5a660130d6f55251b21d1bf9783e23))
* re-import the fan-out protocol at c1e6cb0 ([c7cc180](https://github.com/rknightion/sf2loki/commit/c7cc180a6efcca6d914755c6a1d55f7936e23c64))
* re-render the fan-out protocol from agent-docs ([56b5077](https://github.com/rknightion/sf2loki/commit/56b5077c116f5c31b4bff549b423e4e20ff26e48))
* re-render the fan-out protocol from agent-docs 711db6c ([7d4fe23](https://github.com/rknightion/sf2loki/commit/7d4fe23c30f25316853703760246e25cf5e0549f))
* re-render the fan-out protocol from agent-docs b0d76d8 ([f211e51](https://github.com/rknightion/sf2loki/commit/f211e5187683d0e372058cadb0a3a56c9671bf57))
* reconcile local fan-out overrides with root resolution authority ([c356c02](https://github.com/rknightion/sf2loki/commit/c356c029ec7928660f44fce8640df573015a03a4))
* rename docker.yml to publish.yml and document the RC channel ([24a6afa](https://github.com/rknightion/sf2loki/commit/24a6afa765efd0f6333730931fb33d6c817ff312))
* say where the work is tracked now that the issue tracker is empty ([ae30750](https://github.com/rknightion/sf2loki/commit/ae30750d80c5e68af78c859279578a06911f78ba))
* sync agent-docs, a wave's launch message is a file not a chat block ([6885085](https://github.com/rknightion/sf2loki/commit/68850852c0ee73059154909c0a990d1494a7a10f))
* sync approved fan-out scheduling and route verification ([0a352b6](https://github.com/rknightion/sf2loki/commit/0a352b628d4888d86e593cfbf9f535e43013973b))
* sync Astra routing and default wave reports to files ([8f7f61a](https://github.com/rknightion/sf2loki/commit/8f7f61a682e6cab59de8ccd41b07495ee4495a63))
* sync authorised Astra root judgement ([f7f25ef](https://github.com/rknightion/sf2loki/commit/f7f25ef9f775e152bffb2d3bc6bde521f1a8cac1))
* sync authorised Astra root judgement ([fc1ab0e](https://github.com/rknightion/sf2loki/commit/fc1ab0edf4ae975c7b008eee8f1e518b56f07c7e))
* sync cost-aware fan-out routing and prompt guidance ([0595e70](https://github.com/rknightion/sf2loki/commit/0595e70c0dd87cfa70e18a4e8277b6267f557e0d))
* sync fan-out async decision-only guidance ([ddb9550](https://github.com/rknightion/sf2loki/commit/ddb9550fa347fb6465c34e98fa4c7967af396cfa))
* sync fan-out protocol from agent-docs ad7abd2 ([8e528e4](https://github.com/rknightion/sf2loki/commit/8e528e43d21f47e464fb0499439bbaa187130cda))
* sync fan-out protocol, delegated root authority for unattended runs ([5efc499](https://github.com/rknightion/sf2loki/commit/5efc4997f456327afee4086457fbaa7f8c29a5d9))
* sync fan-out protocol, explicit add does not bound the commit ([4bb5de2](https://github.com/rknightion/sf2loki/commit/4bb5de25f71491261ae658279c6bdc671137d730))
* sync fixed Astra low orchestration and rescue routing ([f5c615b](https://github.com/rknightion/sf2loki/commit/f5c615b46d360da21b72611e48a131f98be1d8cc))
* sync nineteen-worker Codex fan-out guidance ([88a9327](https://github.com/rknightion/sf2loki/commit/88a93274774f9ba10c9d9bd24734f017604f3b04))
* sync polling and integration contracts ([c2c549d](https://github.com/rknightion/sf2loki/commit/c2c549d554976ef4e21b270d0d2c1621f091d4f9))
* sync root async question policy ([a57105d](https://github.com/rknightion/sf2loki/commit/a57105d8e80492d10cc123e631b8f05a5bc04696))
* sync same-session fan-out recovery contract ([c77c4ac](https://github.com/rknightion/sf2loki/commit/c77c4acbaa719e640966f8faffdfe367d8d0fc05))
* sync wave orchestration and existing-root contracts ([96178ba](https://github.com/rknightion/sf2loki/commit/96178bacaaebe6b76d1210a4df3a9b5661b1d7af))
* sync wave reliability and worktree contracts ([c92d55a](https://github.com/rknightion/sf2loki/commit/c92d55ab96649f869ee8f6e831c0402e261fbf68))
* sync wave-root stage authority and lab-Mac GUI gate ([d70e566](https://github.com/rknightion/sf2loki/commit/d70e566b811f55059a54b1736f8bf0c0c73ad50b))
* **tracker:** align canonical fan-out protocol ([21758a9](https://github.com/rknightion/sf2loki/commit/21758a9f7065bd34f84027e73a2b26364fe18d2f))
* **tracker:** correct the canonical owner in the rendered header ([6d23fea](https://github.com/rknightion/sf2loki/commit/6d23fea5e743fea0972ffb8dea6716ad10951f6a))
* **tracker:** normalise the closed-issues doc title ([0102769](https://github.com/rknightion/sf2loki/commit/0102769172f4f57ce2286bdfa6cbb192ab869a0f))
* **tracker:** re-import the fan-out protocol from canonical ([59d826e](https://github.com/rknightion/sf2loki/commit/59d826efa01869c8958529e19a375eec23f7bdf2))
* **tracker:** render agent documents from the canonical source ([4b476d1](https://github.com/rknightion/sf2loki/commit/4b476d14b666fb5e1c3495d973e21edbee1b03b8))
* use open issues labelled ready as the queue ([#441](https://github.com/rknightion/sf2loki/issues/441)) ([3aac5ca](https://github.com/rknightion/sf2loki/commit/3aac5cafe72e47a3a06f81e04d285d0dcb7bf069))


### Build & CI

* **release:** bump uv.lock with the release version ([#422](https://github.com/rknightion/sf2loki/issues/422)) ([9cd0ee5](https://github.com/rknightion/sf2loki/commit/9cd0ee52db09793f834dd10b65a706f7b906202e))

## [1.0.0](https://github.com/rknightion/sf2loki/compare/v0.2.0...v1.0.0) (2026-07-03)


### ⚠ BREAKING CHANGES

* **config:** configs containing unknown keys, generic login_url with auth_mode=client_credentials, or invalid identifiers now fail startup validation. Generated config artifacts regenerated.
* **sink:** per-entry drop accounting moved from sf2loki_loki_push{outcome="dropped"} to sf2loki_loki_entries_dropped{reason}; sink.loki.labels may no longer set source/event_type (startup error). Grafana dashboard regenerated accordingly.

### Features

* **app:** wire ApexLogSource + apexlog checkpoint metric ([a234c34](https://github.com/rknightion/sf2loki/commit/a234c34a1d303f647f512b90a250e563a1a05487))
* **app:** wire multi-key commit, cache reset, async close, epoch fence, entry-cost, concurrent auth probe ([73101d7](https://github.com/rknightion/sf2loki/commit/73101d795416f8a068372e062904fa0c083a9aeb)), closes [#47](https://github.com/rknightion/sf2loki/issues/47) [#48](https://github.com/rknightion/sf2loki/issues/48) [#49](https://github.com/rknightion/sf2loki/issues/49) [#52](https://github.com/rknightion/sf2loki/issues/52) [#54](https://github.com/rknightion/sf2loki/issues/54) [#56](https://github.com/rknightion/sf2loki/issues/56) [#67](https://github.com/rknightion/sf2loki/issues/67) [#68](https://github.com/rknightion/sf2loki/issues/68)
* **cli:** sf2loki backfill — one-shot historical EventLogFile backfill ([df6f2f0](https://github.com/rknightion/sf2loki/commit/df6f2f00e05d6ec9178ab3b3a6c629a41775ba1c)), closes [#23](https://github.com/rknightion/sf2loki/issues/23)
* **cli:** sf2loki doctor — live end-to-end preflight diagnostics ([5a8d26d](https://github.com/rknightion/sf2loki/commit/5a8d26d1f1e3b1e678ff4e228abe480639079b2a)), closes [#22](https://github.com/rknightion/sf2loki/issues/22)
* **cli:** sf2loki state show/set/delete + poison-checkpoint recovery runbook ([62fab37](https://github.com/rknightion/sf2loki/commit/62fab379db8ec037b70df6f29c286b05d0563962)), closes [#63](https://github.com/rknightion/sf2loki/issues/63)
* **config:** add gcs state store + k8s_lease coordinator config seams ([fc55723](https://github.com/rknightion/sf2loki/commit/fc557231a4e8024603d09f816e2256af05c5be48))
* **config:** config and metric surface for operability followups ([5f00bf7](https://github.com/rknightion/sf2loki/commit/5f00bf7c5d66e964e921b80e35a01ca3ce2d4899))
* **config:** eventlog_objects per-object big_object flag ([0678da5](https://github.com/rknightion/sf2loki/commit/0678da5c596e46d930f185aef8d79f43d614fd67))
* **config:** forbid unknown keys, validate identifiers, fail fast on misconfig ([9702558](https://github.com/rknightion/sf2loki/commit/97025580cca4df8ed4bc0fa34937bd6a3980a4c9))
* **config:** sources.apexlog polling source config ([568ade7](https://github.com/rknightion/sf2loki/commit/568ade75d003653382adcad3ff9499347db07566))
* **coordinate:** Kubernetes Lease coordinator backend ([0ec2a18](https://github.com/rknightion/sf2loki/commit/0ec2a181c64d8ff5288ea1a5f38c9d7515f3469d)), closes [#36](https://github.com/rknightion/sf2loki/issues/36)
* **docs:** align docs site with m7kni.io brand + server-side SEO/LLM metadata ([4bf82de](https://github.com/rknightion/sf2loki/commit/4bf82de9f83813347679ebca4cc193e44e1344eb)), closes [#76](https://github.com/rknightion/sf2loki/issues/76)
* **doctor:** probe the configured state/OTLP/coordinator + unsalted-hash warn ([1735bef](https://github.com/rknightion/sf2loki/commit/1735bef120bb796c77d3584386cb4aac23e1e9d3)), closes [#59](https://github.com/rknightion/sf2loki/issues/59)
* **doctor:** warn when apexlog enabled but no active TraceFlags ([a861fc9](https://github.com/rknightion/sf2loki/commit/a861fc94ed4b96d7a547586651ff26f32db54c1e))
* **eventlog_objects:** abort the big-object drain promptly on shutdown ([1ac5b3a](https://github.com/rknightion/sf2loki/commit/1ac5b3a5af410f50a1e2ba58171538b3e1e5dd47)), closes [#34](https://github.com/rknightion/sf2loki/issues/34)
* **eventlog_objects:** big_object DESC descending-drain query mode ([f39a465](https://github.com/rknightion/sf2loki/commit/f39a4654425f46880f099917ec3321b20c969b53)), closes [#34](https://github.com/rknightion/sf2loki/issues/34)
* **eventlog_objects:** big-object hint, preset, docs ([14ddaa8](https://github.com/rknightion/sf2loki/commit/14ddaa83838338b2c4ec0856e5100189b669adbc)), closes [#34](https://github.com/rknightion/sf2loki/issues/34)
* freeze wave-1 seams — transforms/sampling/egress config, new metrics, doctor+backfill CLI stubs ([72a079e](https://github.com/rknightion/sf2loki/commit/72a079eb303c77c5f5f2eaffc0bdc359f7825694))
* freeze wave-2 seams — coordinate/state config, state-store factory, ELF concurrency knob ([69e446c](https://github.com/rknightion/sf2loki/commit/69e446cb76ae830edb9c0701fdd5d373b7df19e6))
* **grafana:** add leader-count anomaly alert (leaderless gap / split-brain) ([da2742f](https://github.com/rknightion/sf2loki/commit/da2742f6cd3e6120d6f8801249492e62b69cf3e1))
* **grafana:** hand-authored v2 dashboard suite + Grafana-managed rule pack ([9df258b](https://github.com/rknightion/sf2loki/commit/9df258befb4f7893741207898485a87b72c5427c)), closes [#58](https://github.com/rknightion/sf2loki/issues/58)
* **ha:** active-passive failover via a file-lease coordinator with commit fencing ([6fa5a54](https://github.com/rknightion/sf2loki/commit/6fa5a541266918723a87052f5dfb26e84e3f2169)), closes [#29](https://github.com/rknightion/sf2loki/issues/29)
* **helm:** production Helm chart, published as an OCI chart; drop deploy/k8s examples ([06a2a82](https://github.com/rknightion/sf2loki/commit/06a2a82f66561ed625aed99d4cc609ef89dd27cf)), closes [#73](https://github.com/rknightion/sf2loki/issues/73) [#74](https://github.com/rknightion/sf2loki/issues/74) [#75](https://github.com/rknightion/sf2loki/issues/75)
* **metrics:** apexlog ingest/download counters ([2657406](https://github.com/rknightion/sf2loki/commit/2657406ff97a44af9967814aa8c4814be7db69ed))
* multi-org ingestion from a single process ([57b314a](https://github.com/rknightion/sf2loki/commit/57b314a8e1e69012b37ffde6842763f0d0607add)), closes [#31](https://github.com/rknightion/sf2loki/issues/31)
* **obs:** byte-aware queue bounding and liveness-derived readiness ([2664aaa](https://github.com/rknightion/sf2loki/commit/2664aaa867cdb55670070de3016898be55181e6f)), closes [#16](https://github.com/rknightion/sf2loki/issues/16) [#17](https://github.com/rknightion/sf2loki/issues/17)
* **obs:** generated Grafana alert-rule pack + histogram lag panels ([1920764](https://github.com/rknightion/sf2loki/commit/1920764932c95538b3d59d73869b3ff2f83e2756)), closes [#28](https://github.com/rknightion/sf2loki/issues/28)
* **pipeline:** per-lane queues so bulk can't starve streaming ([33b579f](https://github.com/rknightion/sf2loki/commit/33b579fa271139fe366212e82f8c84529d780d86)), closes [#53](https://github.com/rknightion/sf2loki/issues/53)
* publish to PyPI via trusted publishing (pip/pipx/uv install path) ([0fa7f99](https://github.com/rknightion/sf2loki/commit/0fa7f99beb9e90955e8df2c5ac58d194fcb332aa)), closes [#32](https://github.com/rknightion/sf2loki/issues/32)
* **pubsub:** periodic wildcard re-discovery and runtime overlap filtering ([dd617c9](https://github.com/rknightion/sf2loki/commit/dd617c96895e5080811f8c65d0161ccd231aa9d5)), closes [#14](https://github.com/rknightion/sf2loki/issues/14) [#15](https://github.com/rknightion/sf2loki/issues/15)
* **salesforce:** ApexLogClient (tooling listing + body download) ([fb1c7d3](https://github.com/rknightion/sf2loki/commit/fb1c7d30a86b999b749c3f668faabd9f84307e73))
* **sink:** egress guardrails — rate caps + persisted daily byte budget ([1fa4de7](https://github.com/rknightion/sf2loki/commit/1fa4de791d6a230f457a583f0c53e53ebad8b614)), closes [#26](https://github.com/rknightion/sf2loki/issues/26)
* **soql:** tooling-query mode for the Tooling API ([a9c0185](https://github.com/rknightion/sf2loki/commit/a9c018519fae55c05c596eff62a941054c9f9fac))
* **sources:** ApexLogSource — Tooling API debug-log polling ([467d217](https://github.com/rknightion/sf2loki/commit/467d217be01c298fb3cdeaf099e80bdc0c46716e))
* **sources:** declarative PII transforms + deterministic sampling ([68e7356](https://github.com/rknightion/sf2loki/commit/68e7356492ffb48845694d3f29ded4f6ca7cc088)), closes [#27](https://github.com/rknightion/sf2loki/issues/27)
* **sources:** per-object poll timers, poll-error metrics, deterministic timestamps, hardening ([d802659](https://github.com/rknightion/sf2loki/commit/d8026598be4cf31f93f33325953d480d4f447167)), closes [#18](https://github.com/rknightion/sf2loki/issues/18) [#19](https://github.com/rknightion/sf2loki/issues/19) [#20](https://github.com/rknightion/sf2loki/issues/20) [#21](https://github.com/rknightion/sf2loki/issues/21)
* **state:** bounded retry on transient object-store errors ([b7dc419](https://github.com/rknightion/sf2loki/commit/b7dc419503b64668bf96c1cfb93c9f6838b85da0)), closes [#44](https://github.com/rknightion/sf2loki/issues/44)
* **state:** GCS checkpoint store backend ([e1df40a](https://github.com/rknightion/sf2loki/commit/e1df40ae936be6e200ed737bcaef93207556ab42)), closes [#37](https://github.com/rknightion/sf2loki/issues/37)
* **state:** S3-compatible checkpoint store for stateless deployments ([07ed785](https://github.com/rknightion/sf2loki/commit/07ed785f3e63bb203b89d1350cf2e27144f1d42b)), closes [#30](https://github.com/rknightion/sf2loki/issues/30)
* wire gcs store + k8s_lease coordinator into the composition root ([7ae8672](https://github.com/rknightion/sf2loki/commit/7ae8672cb2e75e7fc2a1102ea47b194f6857af5b))


### Bug Fixes

* **apexlog:** compound (StartTime, Id) cursor + checkpoint-only tokens ([4538201](https://github.com/rknightion/sf2loki/commit/45382016c21008fde9e3245c231cedddacf7a805)), closes [#39](https://github.com/rknightion/sf2loki/issues/39)
* **backfill:** namespace the checkpoint key per org ([4bd1b0c](https://github.com/rknightion/sf2loki/commit/4bd1b0c85afacfd82b9fd9b28d28c8dfe59f7635)), closes [#40](https://github.com/rknightion/sf2loki/issues/40)
* **config:** use a pollable LoginHistory example in the docker eventlog_objects block ([b3d3f72](https://github.com/rknightion/sf2loki/commit/b3d3f72f09c9a9879acaaa086bcfca659eabd49d))
* **coordinate:** file lease contests on unreadable lease + durable epoch token ([6e6ec77](https://github.com/rknightion/sf2loki/commit/6e6ec7759f241fe6b276d4ba77802856d8da7ba4)), closes [#50](https://github.com/rknightion/sf2loki/issues/50)
* **coordinate:** k8s lease observedTime staleness + null-field tolerance ([da39549](https://github.com/rknightion/sf2loki/commit/da39549d92346ae590e8a0097c98469672bea02f)), closes [#51](https://github.com/rknightion/sf2loki/issues/51) [#62](https://github.com/rknightion/sf2loki/issues/62)
* **coordinate:** surrender k8s leadership when the Lease is deleted ([bb00032](https://github.com/rknightion/sf2loki/commit/bb000329c71781df47b0404dbfb2989147bf5518)), closes [#37](https://github.com/rknightion/sf2loki/issues/37) [#36](https://github.com/rknightion/sf2loki/issues/36)
* **eventlog_objects:** compound cursor, bounded catch-up drain, checkpoint tokens ([40496fb](https://github.com/rknightion/sf2loki/commit/40496fbcc196b19e88729ec08ca4bad69c2884db)), closes [#38](https://github.com/rknightion/sf2loki/issues/38) [#46](https://github.com/rknightion/sf2loki/issues/46)
* **eventlog_objects:** dedup big-object boundary record across poll cycles ([2a7a8c3](https://github.com/rknightion/sf2loki/commit/2a7a8c3cb8c13b5aafbc7f287724447c27b92798)), closes [#34](https://github.com/rknightion/sf2loki/issues/34)
* **eventlogfile:** csv field cap, mid-file abandon, per-request clock skew ([bf2f0ff](https://github.com/rknightion/sf2loki/commit/bf2f0ff9fd49a77a5909eff5a0dee72b9c1518bf)), closes [#41](https://github.com/rknightion/sf2loki/issues/41) [#64](https://github.com/rknightion/sf2loki/issues/64) [#66](https://github.com/rknightion/sf2loki/issues/66)
* **grafana:** don't show Loki push success rate as 0% when idle ([f53a5e9](https://github.com/rknightion/sf2loki/commit/f53a5e9b4d2a7de230be8ef893a81d4d467f3056))
* **pubsub:** deterministic timestamp, in-loop checkpoint load, trailer-gated redrain, decode visibility ([7397e5a](https://github.com/rknightion/sf2loki/commit/7397e5a3539ff6a49d61a4d4706f9cace7a734e1)), closes [#42](https://github.com/rknightion/sf2loki/issues/42) [#43](https://github.com/rknightion/sf2loki/issues/43) [#45](https://github.com/rknightion/sf2loki/issues/45) [#65](https://github.com/rknightion/sf2loki/issues/65)
* **pubsub:** self-heal expired replay ids, checkpoint keepalives, detect dead streams ([6cc9946](https://github.com/rknightion/sf2loki/commit/6cc994677d74e5255e211f593ea6226448e77d49))
* **sink:** retry Loki auth errors instead of dropping; crash on consumer death ([8223fb3](https://github.com/rknightion/sf2loki/commit/8223fb39f0a6397bdb21d0808e518ec80a5eb7cf))
* **sources:** stop losing ELF files to transient failures; stream CSVs; harden polling and state ([94e7521](https://github.com/rknightion/sf2loki/commit/94e7521190d0598cf03daa812cb38d68647b2627))


### Performance Improvements

* **eventlogfile:** bounded-concurrency per-cycle type processing ([9c9a821](https://github.com/rknightion/sf2loki/commit/9c9a821673f175b6950f2d3c66c91c53396c6601)), closes [#25](https://github.com/rknightion/sf2loki/issues/25)
* **loki:** offload batch encode to a thread above a size threshold ([8ec2ae8](https://github.com/rknightion/sf2loki/commit/8ec2ae831fda1f2a98874585c3e72cb18045ecf6)), closes [#55](https://github.com/rknightion/sf2loki/issues/55)
* **pipeline:** encode each line's UTF-8 length once on the hot path ([98868dd](https://github.com/rknightion/sf2loki/commit/98868dd61e1a177a44b337e845237640efdfff5c)), closes [#69](https://github.com/rknightion/sf2loki/issues/69)


### Code Refactoring

* **coordinate:** thread acquired k8s lease into _hold, drop redundant read ([e1dddeb](https://github.com/rknightion/sf2loki/commit/e1dddebd15b5d190672254262786981213ebfc23)), closes [#36](https://github.com/rknightion/sf2loki/issues/36)
* **eventlog_objects:** extract shared _emit_record helper ([d7bcddf](https://github.com/rknightion/sf2loki/commit/d7bcddf10b7d041c2b64495edbd527062354096f))


### Documentation

* add CLAUDE.md with git/commit + issue-reference conventions ([acdeed7](https://github.com/rknightion/sf2loki/commit/acdeed79558cd6c6c0888a215d98b4c66653bf70))
* **apexlog:** document the ApexLog source, prerequisites, and API cost ([393faeb](https://github.com/rknightion/sf2loki/commit/393faebfc21c19ceb21302735487d30bc6b797d0))
* author all v1 content pages across the docs site ([4428eec](https://github.com/rknightion/sf2loki/commit/4428eec8546c6e52661fae5a5fe29f3300179812))
* **deploy:** released-tag default, k8s manifests, grace alignment, hardening, DESIGN refresh ([c0c9bba](https://github.com/rknightion/sf2loki/commit/c0c9bbae445d37155deedb0aee858a736bfa06bc)), closes [#57](https://github.com/rknightion/sf2loki/issues/57) [#60](https://github.com/rknightion/sf2loki/issues/60) [#61](https://github.com/rknightion/sf2loki/issues/61) [#72](https://github.com/rknightion/sf2loki/issues/72)
* doctor/backfill quickstart, PII+sampling and cost-control guides, alert pack reference ([1e1fad0](https://github.com/rknightion/sf2loki/commit/1e1fad0855b2152386aef4c6fef2767950c8e259))
* **eventlog_objects:** correct stale big-object guidance, note drain shutdown latency ([be28a74](https://github.com/rknightion/sf2loki/commit/be28a742f1e9b6032069614c310b3a358073c0df)), closes [#34](https://github.com/rknightion/sf2loki/issues/34)
* expand CLAUDE.md coverage with per-module files + AGENTS.md symlinks ([d7ced9a](https://github.com/rknightion/sf2loki/commit/d7ced9a355ffea06e25b91797a4e4779a82b3146))
* first-class guidance + preset for custom platform events and CDC ([6198fe3](https://github.com/rknightion/sf2loki/commit/6198fe325fcfad1a98a2ee204d9d22e6200716f4)), closes [#35](https://github.com/rknightion/sf2loki/issues/35)
* GCS checkpoint store + Kubernetes Lease coordinator ([02978a3](https://github.com/rknightion/sf2loki/commit/02978a321aa8f9900839b63be39f2cb9a6f6abba))
* **geo:** content-shape pass for LLM/search retrievability ([c85c5fb](https://github.com/rknightion/sf2loki/commit/c85c5fbd541327cfd2aa17a9ca17a547eb0c3a72))
* **presets:** align event-log-objects preset with the fragment convention ([b03ede6](https://github.com/rknightion/sf2loki/commit/b03ede611f0e30f109ab7550df5b944f2b8824cb)), closes [#34](https://github.com/rknightion/sf2loki/issues/34)
* push to main unprompted (align with global issue-workflow rule) ([547466e](https://github.com/rknightion/sf2loki/commit/547466e4f71473f2552eb428c4da9ebdc2105407))
* **readme:** high-availability and S3 checkpoint store sections ([8b6f52d](https://github.com/rknightion/sf2loki/commit/8b6f52d26e2d13dd017797d70d832a467977fc10))
* record GitHub issues as the source of truth for repo work ([c7d5e97](https://github.com/rknightion/sf2loki/commit/c7d5e977b836e84c5f95a2eb23819449088393de))
* retire DESIGN.md + flat docs, rewire links, add docs-sync workflow ([7c76654](https://github.com/rknightion/sf2loki/commit/7c766548db0893773cee638a4f9990326edd54a6))
* scaffold zensical documentation site (frozen nav seam) ([5138ee1](https://github.com/rknightion/sf2loki/commit/5138ee1bbede2b808ac4795d3d7780b3a82b9667))


### Build & CI

* **deps:** lock gcs + k8s optional extras ([8dfa8b0](https://github.com/rknightion/sf2loki/commit/8dfa8b034e8553de50393dbf89cac80d65536e52))

## [0.2.0](https://github.com/rknightion/sf2loki/compare/v0.1.0...v0.2.0) (2026-07-01)


### Features

* **app:** pipeline + composition root + CLI (T11) ([09dc1bd](https://github.com/rknightion/sf2loki/commit/09dc1bd6823673d6f8723331f4d2664e1ac12b52))
* **auth:** JWT bearer TokenProvider (T2) ([07107f2](https://github.com/rknightion/sf2loki/commit/07107f2e1305c44b9ed22c43d572b743d109b9cc))
* **auth:** OAuth client_credentials mode + sandbox/production toggle ([6bfbccd](https://github.com/rknightion/sf2loki/commit/6bfbccd1b55e66a971648e1029385a01a5f162f0))
* **cli:** --check flag for offline config + wiring validation ([5f63dea](https://github.com/rknightion/sf2loki/commit/5f63dea1833eaf99dea222f2fc8ad41dc4fae896))
* **cli:** add 'config example|reference|schema' subcommand ([6c5dac5](https://github.com/rknightion/sf2loki/commit/6c5dac5f1ea4a0991540a90216ba09a5224bedeb))
* **configdoc:** generate annotated example YAML from the model ([a54ef77](https://github.com/rknightion/sf2loki/commit/a54ef77095f0937e2a5a944a7f00499fb7b69746))
* **configdoc:** generate markdown reference + json schema ([474b620](https://github.com/rknightion/sf2loki/commit/474b620545d4635e8bcebc21fb481d69a8b98fce))
* **config:** generate example + reference from schema; add drift gate ([d733f7e](https://github.com/rknightion/sf2loki/commit/d733f7e3dbb9b9026f79ad81cd6386977f96ee41))
* **deploy:** enable org-limits metric poller in docker config ([3149d9b](https://github.com/rknightion/sf2loki/commit/3149d9b13d1790ba79265945bc6ed5bfd326d800))
* **deploy:** persist checkpoint to a bind-mounted ./state volume ([e78bf4a](https://github.com/rknightion/sf2loki/commit/e78bf4adcfee8805180cb617116a2b98ef3ce9dd))
* **docker:** docker-compose run path + readiness-based healthcheck ([9ce8836](https://github.com/rknightion/sf2loki/commit/9ce8836a2faa4a49d986efa2dca907e4c9095c20))
* **eventlogfile:** hourly-ELF resiliency hardening + close ko.md gaps ([4559c00](https://github.com/rknightion/sf2loki/commit/4559c001b1ff0de24536114c9584f51fc460df34))
* **labels:** always emit job + service_name, auto-derive environment ([e9b0b86](https://github.com/rknightion/sf2loki/commit/e9b0b8653e645ad544cefe352f307b650b9004d3))
* **loki:** label guard + protobuf/json encoders (T5) ([ae98268](https://github.com/rknightion/sf2loki/commit/ae98268f19ccd3ebc8ec83d053a73ab21a49dab3))
* **loki:** LokiSink HTTP push with retry + 413 split (T6) ([e7b6526](https://github.com/rknightion/sf2loki/commit/e7b65263e85f4ee93b33d4a91f1e79a9ec054cc4))
* **obs:** metrics, health, structured logging (T8) ([8089fa4](https://github.com/rknightion/sf2loki/commit/8089fa442c39775f77ee0e02f08e0c6869d571ef))
* **obs:** OTel-native metrics via OTLP + Salesforce org-limit metrics ([d2bfbdb](https://github.com/rknightion/sf2loki/commit/d2bfbdb5ad178496160b8863e31065b3f6f40496))
* **obs:** push metrics to Grafana Cloud over OTLP by default ([7a84ee1](https://github.com/rknightion/sf2loki/commit/7a84ee11a1e66e5c05ffd53bf0bf5c9e342caf68))
* **obs:** startup banner + pubsub/pipeline operational logging ([6306905](https://github.com/rknightion/sf2loki/commit/6306905ca2e016f2956c88ab3d9e7bf42fe79232))
* **obs:** wire the remaining unwired metrics through ([ef8482a](https://github.com/rknightion/sf2loki/commit/ef8482a01d9dc3493794eb57543289afd180c233))
* **packaging:** Dockerfile, k8s manifests, CI, docs (T12) ([34c9d16](https://github.com/rknightion/sf2loki/commit/34c9d16132a05155daf3f2f2c47e235dbd80c9a2))
* project skeleton, frozen seams, proto stubs, config (T1) ([d92f25c](https://github.com/rknightion/sf2loki/commit/d92f25c50e97068f85619dbbcc77ae472859e651))
* **salesforce:** Pub/Sub gRPC client + Avro codec (T3) ([f62a074](https://github.com/rknightion/sf2loki/commit/f62a074d2dadc279b9af81422f42febad1244b28))
* **shaping:** derive a per-event log level as structured metadata ([e44e6cf](https://github.com/rknightion/sf2loki/commit/e44e6cfd161c2d4d24668f5fb10bf7e44a4aa92c))
* **sources:** auto-discover Pub/Sub streams; precedence-aware ELF overlap ([18da0d5](https://github.com/rknightion/sf2loki/commit/18da0d507c8505c9b07e52cf0febf4dbf6618730))
* **sources:** discover EventLogFile EventTypes with a "*" wildcard ([bc2c29e](https://github.com/rknightion/sf2loki/commit/bc2c29e08201c950f2b3f21e06b5b735a7c6c679))
* **sources:** EventLogFile ingestion (Phase 3) + either/or docs ([b425acc](https://github.com/rknightion/sf2loki/commit/b425acc91d0b67602c8479e1d4df8f84339ec175))
* **sources:** EventLogFile source stub (T10) ([7ca6b45](https://github.com/rknightion/sf2loki/commit/7ca6b45fbd89811ffd1cbd3d7965dffc7821fd1e))
* **sources:** ingest a broad EventLogFile mix on the Daily interval ([9c35aa2](https://github.com/rknightion/sf2loki/commit/9c35aa2553849716614ef2aec5ef5dabd880cc5c))
* **sources:** per-event-type ELF routing + Loki per-line byte cap ([40569c2](https://github.com/rknightion/sf2loki/commit/40569c2702b8af054926168a5d7699e2aa08cc61))
* **sources:** Phase 2/3 seams — overlap guard, ELF config/metrics, timestamp + sink hardening ([dff7982](https://github.com/rknightion/sf2loki/commit/dff7982956270d937e53f0baf9c56d92a8576ffe))
* **sources:** Pub/Sub streaming source (T4) ([9171a02](https://github.com/rknightion/sf2loki/commit/9171a0261bb059c484c2f490f58e96520f4a3601))
* **sources:** SOQL client + eventlog_objects source (T9) ([856f04e](https://github.com/rknightion/sf2loki/commit/856f04ef6c11d50f886e5157482baa043aa5b859))
* **state:** file + configmap checkpoint stores (T7) ([0b34521](https://github.com/rknightion/sf2loki/commit/0b3452195e70a26036ca47a800a4f95bf3790699))
* **tooling:** broaden generator API/EventLogFile coverage ([0c31277](https://github.com/rknightion/sf2loki/commit/0c3127759f836c0c30f9501cfbed631533279358))
* **tooling:** CSV-driven diverse data + reliable generator cleanup ([3a01846](https://github.com/rknightion/sf2loki/commit/3a01846ff837ef28cdbeca81b3412347604d85a4))


### Bug Fixes

* **app:** bound graceful shutdown to shutdown_grace ([32b868e](https://github.com/rknightion/sf2loki/commit/32b868ef57bbe8ee32adcfabcae8fc845cd1c922))
* **configdoc:** comment out inline secrets in example so *_file isn't shadowed ([bc81d6d](https://github.com/rknightion/sf2loki/commit/bc81d6db7679e1edc9ce2095623d6333b7c41c4f))
* **configdoc:** mark required secret leaves; add regression tests for list/alias/undefined rendering ([1d3977b](https://github.com/rknightion/sf2loki/commit/1d3977b1e5f4720c20c914206bc54e9b86860899))
* **config:** duration shorthand + ${ENV} interpolation (DESIGN §11) ([148c5a4](https://github.com/rknightion/sf2loki/commit/148c5a43efedd372d8d469dfbd30dfecf8dbdc77))
* **pubsub:** create gRPC channel lazily inside the running event loop ([69c1150](https://github.com/rknightion/sf2loki/commit/69c1150997bc28cf0388405086fb79827740908c))
* **pubsub:** invalidate token on UNAUTHENTICATED so streams self-heal ([43c6119](https://github.com/rknightion/sf2loki/commit/43c61193f9c6f9e93418e59ef9d2d8e5d6366f37))
* **pubsub:** use ChangeEventHeader.commitTimestamp for CDC entry timestamp ([575e8a1](https://github.com/rknightion/sf2loki/commit/575e8a1194d4e8705f813b1901b4f0ad6899dffc))
* **sources:** eventlog_objects entry timestamp uses configured timestamp_field ([561946c](https://github.com/rknightion/sf2loki/commit/561946c640eb6593ec09a320a7e84741ea2fe4df))
* **sources:** ingest EventLogFile on the Hourly interval, not Daily ([faac02a](https://github.com/rknightion/sf2loki/commit/faac02ae13982fb3d4f84a834f84909ca33cc87b))
* **sources:** SOQL-safe datetime literals + dropped-metric count (review) ([0105924](https://github.com/rknightion/sf2loki/commit/0105924a1fa2476c4446ef9624206bcd077e9d6a))


### Code Refactoring

* **config:** make field docs machine-readable via Field(description) ([ca4b6e2](https://github.com/rknightion/sf2loki/commit/ca4b6e2ba867cbcb2fe930552e683971d598ca5f))
* **state:** drop Kubernetes/ConfigMap backend, file store only ([ec11398](https://github.com/rknightion/sf2loki/commit/ec113989785a4a07da2abdcb3dfac1d3f8793b96))


### Documentation

* add Phase 0 design (DESIGN.md) ([39e7cc3](https://github.com/rknightion/sf2loki/commit/39e7cc3851df0451c0407b8135445327f8df3612))
* **config:** document generated config reference + drift gate ([50f60e5](https://github.com/rknightion/sf2loki/commit/50f60e5fbee1d1ff3fd37e6fcf9b53c6264563d5))
* correct OAuth scopes — refresh_token required for pre-authorized JWT bearer ([b0c9d51](https://github.com/rknightion/sf2loki/commit/b0c9d514dfbadcdef5e7317c6abf9028125e6a49))
* dedupe to single source of truth + add generator doc ([0d0b931](https://github.com/rknightion/sf2loki/commit/0d0b931167d607516d7ccd7ae7ef1722e3769267))
* **readme:** full External Client App + JWT bearer setup walkthrough ([a9c9d8d](https://github.com/rknightion/sf2loki/commit/a9c9d8d76c30c5d6e37e7d71207f9ae1135f79d5))


### Build & CI

* **docker:** pull the GHCR :main image by default ([26aea13](https://github.com/rknightion/sf2loki/commit/26aea1370b4d21aa4169dff98256fc87e6b05403))
