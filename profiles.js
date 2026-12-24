function loadNumberedProfiles(env = process.env) {
  const profiles = [];

  for (let i = 1; ; i += 1) {
    const apiKey = env[`EQOPAY_API_KEY_${i}`];
    const email = env[`EQOPAY_EMAIL_${i}`];

    if (!apiKey && !email) break;
    if (!apiKey || !email) {
      throw new Error(
        `Incomplete pair for index ${i}: set both EQOPAY_API_KEY_${i} and EQOPAY_EMAIL_${i}`
      );
    }

    profiles.push({
      slot: i,
      label: `slot-${i}`,
      apiKey: String(apiKey).trim(),
      email: String(email).trim(),
    });
  }

  // Fallback if only the original single pair is set
  if (profiles.length === 0 && env.EQOPAY_API_KEY && env.EQOPAY_EMAIL) {
    profiles.push({
      slot: 1,
      label: "slot-1",
      apiKey: String(env.EQOPAY_API_KEY).trim(),
      email: String(env.EQOPAY_EMAIL).trim(),
    });
  }

  if (profiles.length === 0) {
    throw new Error("Set EQOPAY_API_KEY_1 and EQOPAY_EMAIL_1 in environment variables");
  }

  return profiles;
}

class NumberedProfileRotator {
  constructor(profiles, rotateEvery = 5) {
    this.profiles = profiles;
    this.rotateEvery = Math.max(1, Number(rotateEvery) || 5);
    this.index = 0;
    this.sentOnCurrent = 0;
  }

  current() {
    return this.profiles[this.index];
  }

  acquire() {
    if (this.sentOnCurrent >= this.rotateEvery && this.profiles.length > 1) {
      const previous = this.current();
      this.index = (this.index + 1) % this.profiles.length;
      this.sentOnCurrent = 0;
      const next = this.current();

      this.sentOnCurrent += 1;
      return {
        rotated: true,
        fromSlot: previous.slot,
        toSlot: next.slot,
        profile: next,
        requestNumberInSlot: this.sentOnCurrent,
      };
    }

    this.sentOnCurrent += 1;
    const profile = this.current();
    return {
      rotated: false,
      fromSlot: profile.slot,
      toSlot: profile.slot,
      profile,
      requestNumberInSlot: this.sentOnCurrent,
    };
  }
}

module.exports = { loadNumberedProfiles, NumberedProfileRotator };
