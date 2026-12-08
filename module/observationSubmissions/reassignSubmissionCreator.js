/**
 * name : observationSubmissions/reassignSubmissionCreator.js
 * Description : Hands a participant's observations and observation submissions from the source coach over to the
 *               target coach when the participant is reassigned.
 *
 * Why this exists: an observation belongs to one coach (`createdBy`) and lists its participants in `entities`;
 * submissions belong to the coach too (`createdBy`) and to one participant (`entityId`). Reassignment used to leave all of
 * that under the source coach, so the target coach's first visit created a second observation / submissions
 * under the target and both coach ids showed up for the same participant.
 *
 * Rules (all of them keep records instead of creating copies where a record can be reused):
 *  - target coach has no observation of the solution, and the source observation holds only this participant
 *      -> the observation itself is updated: createdBy = target.
 *  - target coach already has an observation of the solution
 *      -> participant is added to it (`$addToSet`) and removed from the source observation.
 *  - source observation also holds other participants and the target has none
 *      -> a target observation is the only unavoidable new record (the other participants must stay with the source);
 *         it is cloned from the source observation and holds just this participant.
 *  - submissions of the participant move to that observation and get createdBy = target. If the target observation
 *    already has submissions for the participant the moved ones are renumbered after them (the unique index is
 *    observationId + entityId + submissionNumber). observationInformation.createdBy is updated with createdBy.
 *
 * All earlier coaches count, not only the source coach: the participant's records created by any coach other than the
 * target are handed over (sourceCoachId is only validated / reported). Records created by the participant are kept.
 * Safe to run again: once everything is moved nothing matches any other coach any more.
 * `models` is injected so the logic can be tested without a database.
 */

const DEFAULT_ENTITY_TYPE = 'participant';
const INACTIVE = 'inactive';

const str = (value) => (value === undefined || value === null ? '' : String(value));

/** The id as stored: observations keep ObjectIds in `entities`, submissions keep a string `entityId` */
function idVariants(id, ObjectId) {
  const variants = [str(id)];
  try {
    if (ObjectId && ObjectId.isValid && ObjectId.isValid(id) && String(new ObjectId(id)) === str(id)) {
      variants.push(new ObjectId(id));
    }
  } catch (e) {
    // not an ObjectId: the string form is the only one
  }
  return variants;
}

/**
 * @param {Object} models - { observations, observationSubmissions } mongoose models
 * @param {Object} params
 * @param {String} params.entityId - participant id
 * @param {String} params.sourceCoachId
 * @param {String} [params.participantUserId] - participant's user id; records created by this id are not handed over
 * @param {String} params.targetCoachId
 * @param {String} params.tenantId
 * @param {String} [params.entityType='participant']
 * @param {Function} [ObjectId] - mongoose ObjectId constructor
 * @returns {Object} counts, plus `remainingWithSource` which must be all zero
 */
async function reassignSubmissionCreator(models, params, ObjectId) {
  const { observations, observationSubmissions } = models;
  const entityId = str(params.entityId);
  const source = str(params.sourceCoachId);
  const target = str(params.targetCoachId);
  const tenantId = str(params.tenantId);
  const entityType = params.entityType || DEFAULT_ENTITY_TYPE;
  // Every record of the participant goes to the target coach, whichever earlier coach created it. Only records the
  // target already owns, and anything the participant created themself (user id), are left alone.
  const notTarget = { $nin: [target, str(params.participantUserId)].filter(Boolean) };

  if (!entityId || !source || !target || !tenantId) {
    throw { status: 400, message: 'entityId, sourceCoachId, targetCoachId and tenantId are required' };
  }
  if (source === target) {
    throw { status: 400, message: 'sourceCoachId and targetCoachId must differ' };
  }

  const variants = idVariants(entityId, ObjectId);
  const summary = {
    entityId,
    sourceCoachId: source,
    targetCoachId: target,
    observationsUpdated: 0,
    observationsMerged: 0,
    observationsCreated: 0,
    submissionsUpdated: 0,
    submissionsRenumbered: 0,
  };

  // Observations the source coach holds for this participant, and the observations of their submissions
  const sourceObservations = await observations
    .find({ createdBy: notTarget, tenantId, entityType, entities: { $in: variants } })
    .lean();
  const sourceSubmissions = await observationSubmissions
    .find({ createdBy: notTarget, tenantId, entityId, entityType }, { _id: 1, observationId: 1 })
    .lean();

  const observationIds = new Map();
  sourceObservations.forEach((o) => observationIds.set(str(o._id), o));
  const missing = [
    ...new Set(sourceSubmissions.map((s) => str(s.observationId)).filter((id) => id && !observationIds.has(id))),
  ];
  if (missing.length) {
    const extra = await observations.find({ _id: { $in: missing }, tenantId }).lean();
    extra.forEach((o) => observationIds.set(str(o._id), o));
  }

  for (const observation of observationIds.values()) {
    const observationId = observation._id;
    // Keep the form the source observation stores the participant in (string or ObjectId); string when unknown
    const stored = (observation.entities || []).find((e) => str(e) === entityId) ?? entityId;
    let targetObservationId = observationId;

    if (str(observation.createdBy) !== target) {
      const existing = await observations
        .findOne({
          createdBy: target,
          solutionId: observation.solutionId,
          tenantId,
          orgId: observation.orgId,
          status: { $ne: INACTIVE },
          _id: { $ne: observationId },
        })
        .lean();
      const holdsOthers = (observation.entities || []).some((e) => !variants.map(str).includes(str(e)));

      if (existing) {
        await observations.updateOne({ _id: existing._id }, { $addToSet: { entities: { $each: [stored] } } });
        await observations.updateOne({ _id: observationId }, { $pull: { entities: { $in: variants } } });
        targetObservationId = existing._id;
        summary.observationsMerged++;
      } else if (holdsOthers) {
        const clone = { ...observation, createdBy: target, entities: [stored] };
        ['_id', '__v', 'createdAt', 'updatedAt', 'userProfile'].forEach((key) => delete clone[key]);
        const created = await observations.create(clone);
        await observations.updateOne({ _id: observationId }, { $pull: { entities: { $in: variants } } });
        targetObservationId = created._id;
        summary.observationsCreated++;
      } else {
        await observations.updateOne({ _id: observationId }, { $set: { createdBy: target } });
        summary.observationsUpdated++;
      }
    }

    // Submissions of this participant in that observation that still belong to the source coach
    const submissions = await observationSubmissions
      .find({ observationId, entityId, createdBy: notTarget, tenantId })
      .sort({ submissionNumber: 1 })
      .lean();
    if (!submissions.length) continue;

    const moving = str(targetObservationId) !== str(observationId);
    let next = 0;
    if (moving) {
      const last = await observationSubmissions
        .find({ observationId: targetObservationId, entityId, tenantId }, { submissionNumber: 1 })
        .sort({ submissionNumber: -1 })
        .limit(1)
        .lean();
      next = (last[0] && last[0].submissionNumber) || 0;
    }

    for (const submission of submissions) {
      const set = { createdBy: target };
      // copy of the observation's owner kept inside the submission: only when the submission has it
      if (submission.observationInformation) set['observationInformation.createdBy'] = target;
      if (moving) {
        set.observationId = targetObservationId;
        if (next > 0) {
          next += 1;
          set.submissionNumber = next;
          if (str(submission.title) === `Observation ${submission.submissionNumber}`) set.title = `Observation ${next}`;
          summary.submissionsRenumbered++;
        }
      }
      await observationSubmissions.updateOne({ _id: submission._id }, { $set: set });
      summary.submissionsUpdated++;
    }
  }

  // Submissions whose observation is gone or already the target's: only the owner needs to change
  const strayFilter = { createdBy: notTarget, tenantId, entityId, entityType };
  const withInfo = await observationSubmissions.updateMany(
    { ...strayFilter, observationInformation: { $exists: true } },
    { $set: { createdBy: target, 'observationInformation.createdBy': target } }
  );
  const withoutInfo = await observationSubmissions.updateMany(strayFilter, { $set: { createdBy: target } });
  const modified = (r) => (r && (r.modifiedCount || r.nModified)) || 0;
  summary.submissionsUpdated += modified(withInfo) + modified(withoutInfo);

  // Verification: nothing of this participant may still be owned by another coach
  summary.remainingWithSource = {
    observations: await observations.countDocuments({ createdBy: notTarget, tenantId, entityType, entities: { $in: variants } }),
    observationSubmissions: await observationSubmissions.countDocuments({ createdBy: notTarget, tenantId, entityId, entityType }),
  };
  return summary;
}

module.exports = { reassignSubmissionCreator };
