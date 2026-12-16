
async function startSystem() {
  await loadInstrumentMaster();

  try {
    await loginAngelOne();
    await connectMarketSocket();

    // Load daily index prices first.
    await refreshAllDailyData();

    // Load one-minute indicator history.
    await refreshAllIndicatorData();

    // IMPORTANT: Select ATM options after index prices load.
    refreshOptionContracts();

    // Subscribe selected option contracts.
    subscribeOptionTokens();

    // Historical option closes are display-only.
    await refreshOptionPreviousCloses();

  } catch (error) {
    log("[STARTUP ERROR]", error.message);
    scheduleReconnect();
  }

  // Instrument master and option contract refresh.
  setInterval(async () => {
    if (!masterLoaded) {
      await loadInstrumentMaster();
    }

    if (masterLoaded) {
      refreshOptionContracts();
    }
  }, 60000);

  // Daily data refresh.
  setInterval(() => {
    if (sessionData) refreshAllDailyData();
  }, 300000);

  // Indicator history refresh.
  setInterval(() => {
    if (sessionData) refreshAllIndicatorData();
  }, 300000);

  // Historical option close refresh.
  setInterval(() => {
    if (sessionData) refreshOptionPreviousCloses();
  }, 900000);

  // SSE updates.
  setInterval(() => {
    sendSSE("market", getMarketSnapshot());
    sendSSE("options", optionData);
    sendSSE("paper", getPaperSummary());
  }, 5000);

  // Reconnect monitor.
  setInterval(() => {
    if (
      !socketConnected &&
      !socketConnecting &&
      !reconnectTimer
    ) {
      scheduleReconnect();
    }
  }, 15000);
}
