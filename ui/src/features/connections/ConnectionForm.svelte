<script lang="ts">
  import type { ConnectionUpsertRequest } from '../../lib/types';
  import { testConnection } from '../../lib/desktop';
  import type { TestConnectionResult } from '../../lib/types';

  export let loading = false;
  export let onSave: (request: ConnectionUpsertRequest) => Promise<void>;
  export let onCancel: (() => void) | undefined = undefined;

  let name = '';
  let bootstrapServers = '127.0.0.1:9092';
  let securityProtocol = 'PLAINTEXT';
  let saslMechanism = 'SCRAM-SHA-256';
  let saslUsername = '';
  let saslPassword = '';
  let sslCaLocation = '';
  let readOnly = false;
  let testing = false;
  let testResult: TestConnectionResult | null = null;
  let testError = '';
  let testedFingerprint = '';
  const nameFieldId = 'connection-name';
  const bootstrapFieldId = 'connection-bootstrap';
  const protocolFieldId = 'connection-protocol';
  const mechanismFieldId = 'connection-mechanism';
  const usernameFieldId = 'connection-username';
  const passwordFieldId = 'connection-password';
  const caFieldId = 'connection-ca';
  const readonlyFieldId = 'connection-readonly';

  $: currentFingerprint = JSON.stringify({
    bootstrapServers: bootstrapServers.trim(),
    securityProtocol,
    saslMechanism,
    saslUsername: saslUsername.trim(),
    saslPassword: saslPassword ? '__set__' : '',
    sslCaLocation: sslCaLocation.trim(),
    readOnly
  });

  $: if (testResult && testedFingerprint && currentFingerprint !== testedFingerprint) {
    testResult = null;
    testError = '';
    testedFingerprint = '';
  }

  function buildRequest(): ConnectionUpsertRequest {
    return {
      name,
      bootstrapServers,
      securityProtocol,
      saslMechanism: securityProtocol.startsWith('SASL') ? saslMechanism : undefined,
      saslUsername: securityProtocol.startsWith('SASL') ? saslUsername : undefined,
      saslPassword: securityProtocol.startsWith('SASL') ? saslPassword : undefined,
      sslCaLocation:
        securityProtocol.includes('SSL') && sslCaLocation.trim() ? sslCaLocation : undefined,
      readOnly
    };
  }

  async function runTest() {
    testing = true;
    testError = '';
    testResult = null;
    try {
      testResult = await testConnection(buildRequest());
      testedFingerprint = currentFingerprint;
    } catch (err) {
      testError = String(err);
    } finally {
      testing = false;
    }
  }

  async function submit() {
    await onSave(buildRequest());

    name = '';
  }
</script>

<div class="panel connection-form">
  <div class="panel-header">
    <span class="eyebrow">新建连接</span>
    <strong>添加集群</strong>
  </div>

  <div class="form-body">
    <div class="connection-grid">
      <div class="producer-field">
        <label for={nameFieldId}>连接名称</label>
        <input id={nameFieldId} bind:value={name} placeholder="例如：生产集群" />
      </div>

      <div class="producer-field">
        <label for={bootstrapFieldId}>接入地址</label>
        <input
          id={bootstrapFieldId}
          bind:value={bootstrapServers}
          placeholder="例如：kafka-1:9092,kafka-2:9092"
        />
      </div>

      <div class="producer-field span-2">
        <label for={protocolFieldId}>安全协议</label>
        <select id={protocolFieldId} bind:value={securityProtocol}>
          <option value="PLAINTEXT">PLAINTEXT</option>
          <option value="SSL">SSL</option>
          <option value="SASL_PLAINTEXT">SASL_PLAINTEXT</option>
          <option value="SASL_SSL">SASL_SSL</option>
        </select>
      </div>

      {#if securityProtocol.startsWith('SASL')}
        <div class="producer-field span-2">
          <label for={mechanismFieldId}>SASL 机制</label>
          <select id={mechanismFieldId} bind:value={saslMechanism}>
            <option value="PLAIN">PLAIN</option>
            <option value="SCRAM-SHA-256">SCRAM-SHA-256</option>
            <option value="SCRAM-SHA-512">SCRAM-SHA-512</option>
          </select>
        </div>

        <div class="producer-field">
          <label for={usernameFieldId}>用户名</label>
          <input id={usernameFieldId} bind:value={saslUsername} placeholder="请输入用户名" />
        </div>

        <div class="producer-field">
          <label for={passwordFieldId}>密码</label>
          <input
            id={passwordFieldId}
            bind:value={saslPassword}
            type="password"
            placeholder="请输入密码"
          />
        </div>
      {/if}

      {#if securityProtocol.includes('SSL')}
        <div class="producer-field span-2">
          <label for={caFieldId}>CA 证书路径</label>
          <input id={caFieldId} bind:value={sslCaLocation} placeholder="例如：/path/to/ca.pem" />
        </div>
      {/if}
    </div>

    <label class="checkbox-row" for={readonlyFieldId}>
      <input id={readonlyFieldId} bind:checked={readOnly} type="checkbox" />
      <span>保存为只读连接</span>
    </label>

    <div class="form-actions">
      <button class="ghost-button" on:click={runTest} disabled={loading || testing}>
        {testing ? '测试中...' : '测试连接'}
      </button>
      <div class="form-actions-right">
        {#if onCancel}
          <button class="ghost-button" on:click={onCancel} disabled={loading}>取消</button>
        {/if}
        <button on:click={submit} disabled={loading || testing || !testResult}>
          {loading ? '保存中...' : '保存连接'}
        </button>
      </div>
    </div>

    {#if testResult}
      <div class="test-banner ok">
        {testResult.status}，Broker {testResult.brokerCount}，Topic {testResult.topicCount}
      </div>
    {:else if testError}
      <div class="test-banner err">{testError}</div>
    {/if}
  </div>
</div>
