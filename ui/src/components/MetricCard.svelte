<script lang="ts">
  export let label: string;
  export let value: string | number;
  export let accent = 'slate';
</script>

<div class={`metric-card accent-${accent}`}>
  <span class="metric-label">{label}</span>
  <strong class="metric-value">{value}</strong>
</div>

