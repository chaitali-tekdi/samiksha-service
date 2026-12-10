/**
 * name : observationSubmissions/helper.js
 * author : Akash
 * created-date : 20-Jan-2019
 * Description : Observations Submissions helper functionality.
 */

// Dependencies

let slackClient = require(ROOT_PATH + '/generics/helpers/slackCommunications');
let kafkaClient = require(ROOT_PATH + '/generics/helpers/kafkaCommunications');
const emailClient = require(ROOT_PATH + '/generics/helpers/emailCommunications');
const scoringHelper = require(MODULES_BASE_PATH + '/scoring/helper');
const criteriaHelper = require(MODULES_BASE_PATH + '/criteria/helper');
const questionsHelper = require(MODULES_BASE_PATH + '/questions/helper');
const entityManagementService = require(ROOT_PATH + '/generics/services/entity-management');
const solutionsQueries = require(DB_QUERY_BASE_PATH + '/solutions');
const validateEntities = process.env.VALIDATE_ENTITIES ? process.env.VALIDATE_ENTITIES : 'OFF';
const criteriaQuestionHelper = require(MODULES_BASE_PATH + '/criteriaQuestions/helper')
const projectService = require(ROOT_PATH + '/generics/services/project')

/**
 * ObservationSubmissionsHelper
 * @class
 */
module.exports = class ObservationSubmissionsHelper {
  /**
   * Hand a reassigned participant's observations and submissions over from the source coach to the target coach.
   * Only records owned (`createdBy`) by `sourceId` are touched; records of anyone else (supervisor, support provider,
   * the participant) and of other participants stay as they are. An observation is a coach's record that lists its
   * participants in `entities`; a submission belongs to one participant (`entityId`) and to the coach (`createdBy`).
   *  - target has no observation of the solution and the source observation holds only this participant
   *      -> the observation itself moves: createdBy = target.
   *  - target already has an observation of the solution -> participant is added to it, removed from the source one.
   *  - source observation also holds other participants and the target has none -> a target observation is cloned
   *      with just this participant; the others stay with the source.
   *  - the participant's source-owned submissions follow their observation and get createdBy = target (also
   *      observationInformation.createdBy when present). If the target observation already has submissions of the
   *      participant they are renumbered after them (unique index: observationId + entityId + submissionNumber).
   *  - source-owned submissions whose observation is missing only get the new owner (second step below).
   * Safe to run again: once moved, nothing matches `sourceId` any more.
   * @method
   * @name reassignSubmissionCreator
   * @param {Object} params
   * @param {String} params.entityId - participant's entity id
   * @param {String} params.entityType - entity type of the participant, e.g. "participant"
   * @param {String} params.sourceId - coach the participant moves from
   * @param {String} params.targetId - coach the participant moves to
   * @param {String} params.tenantId
   * @param {String} [params.userId] - participant's user id (not used to select records)
   * @returns {Promise<Object>} counts of what moved, and `remainingWithSource` (must be 0)
   */
  static async reassignSubmissionCreator(params) {
    const { observations, observationSubmissions } = database.models;
    // createdBy / ids are stored as strings or ObjectIds depending on the collection: compare them as strings
    const str = (value) => (value === undefined || value === null ? '' : String(value));
    const entityId = str(params.entityId);
    // entityType comes from the request (no default): it scopes every query below to this kind of entity
    const entityType = str(params.entityType);
    const source = str(params.sourceId);
    const target = str(params.targetId);
    const tenantId = str(params.tenantId);

    if (!entityId || !entityType || !source || !target || !tenantId) {
      throw { status: 400, message: 'entityId, entityType, sourceId, targetId and tenantId are required' };
    }
    // Handing a record over to its current owner would be a no-op that only hides a wrong request
    if (source === target) {
      throw { status: 400, message: 'sourceId and targetId must differ' };
    }

    // The participant id in both stored forms: observations.entities holds ObjectIds, submissions.entityId a string.
    // Matching on both finds the participant whichever form a record uses.
    const variants = [entityId];
    if (ObjectId.isValid(entityId) && String(new ObjectId(entityId)) === entityId) variants.push(new ObjectId(entityId));
    const variantStrings = variants.map(str);

    const summary = {
      entityId,
      sourceId: source,
      targetId: target,
      observationsUpdated: 0,
      observationsMerged: 0,
      observationsCreated: 0,
      submissionsUpdated: 0,
      submissionsRenumbered: 0,
    };

    // Only records created by the source coach are selected here (and everywhere below), so records of other users
    // (supervisor, support provider, the participant) are never read for update
    const sourceObservations = await observations
      .find({ createdBy: source, tenantId, entityType, entities: { $in: variants } })
      .lean();
    const sourceSubmissions = await observationSubmissions
      .find({ createdBy: source, tenantId, entityId, entityType }, { _id: 1, observationId: 1 })
      .lean();

    // A source-owned submission can sit in an observation the source does not own (so it was not found above):
    // load those observations too, so the submission is moved together with its observation's outcome
    const observationMap = new Map();
    sourceObservations.forEach((o) => observationMap.set(str(o._id), o));
    const missing = [
      ...new Set(sourceSubmissions.map((s) => str(s.observationId)).filter((id) => id && !observationMap.has(id))),
    ];
    if (missing.length) {
      const extra = await observations.find({ _id: { $in: missing }, tenantId }).lean();
      extra.forEach((o) => observationMap.set(str(o._id), o));
    }

    for (const observation of observationMap.values()) {
      const observationId = observation._id;
      // Keep the form this observation stores the participant in (string or ObjectId); string when unknown
      const stored = (observation.entities || []).find((e) => str(e) === entityId) ?? entityId;
      // Where the participant's submissions end up: stays the same unless the observation is merged / cloned below
      let targetObservationId = observationId;

      // Only an observation the source coach owns is reshaped. One owned by someone else (e.g. a supervisor) is left
      // as it is; only the source-owned submissions inside it are handed over further down.
      if (str(observation.createdBy) === source) {
        // Does the target coach already have an observation of the same solution?
        const existing = await observations
          .findOne({
            createdBy: target,
            solutionId: observation.solutionId,
            tenantId,
            orgId: observation.orgId,
            status: { $ne: 'inactive' },
            _id: { $ne: observationId },
          })
          .lean();
        // Other participants on the source observation must stay with the source coach
        const holdsOthers = (observation.entities || []).some((e) => !variantStrings.includes(str(e)));

        if (existing) {
          // Reuse the target's observation: add the participant to it and take them off the source one
          await observations.updateOne({ _id: existing._id }, { $addToSet: { entities: { $each: [stored] } } });
          await observations.updateOne({ _id: observationId }, { $pull: { entities: { $in: variants } } });
          targetObservationId = existing._id;
          summary.observationsMerged++;
        } else if (holdsOthers) {
          // The source observation cannot move (it has other participants): give the target a copy holding only
          // this participant, then take the participant off the source one. The only case that creates a record.
          const clone = { ...observation, createdBy: target, entities: [stored] };
          ['_id', '__v', 'createdAt', 'updatedAt', 'userProfile'].forEach((key) => delete clone[key]);
          const created = await observations.create(clone);
          await observations.updateOne({ _id: observationId }, { $pull: { entities: { $in: variants } } });
          targetObservationId = created._id;
          summary.observationsCreated++;
        } else {
          // Only this participant is on it and the target has none: hand the observation itself over
          await observations.updateOne({ _id: observationId }, { $set: { createdBy: target } });
          summary.observationsUpdated++;
        }
      }

      // The participant's submissions in this observation that the source coach owns. They are handled here, in the
      // observation loop, because they have to follow their observation (new observationId / submission number).
      const submissions = await observationSubmissions
        .find({ observationId, entityId, createdBy: source, tenantId })
        .sort({ submissionNumber: 1 })
        .lean();
      if (!submissions.length) continue;

      // Submissions change observation only when the observation was merged / cloned above
      const moving = str(targetObservationId) !== str(observationId);
      // Highest submission number the participant already has in the target observation: moved ones are numbered
      // after it, because (observationId, entityId, submissionNumber) is unique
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
        // The submission keeps a copy of its observation's owner: update it too, but only when it has one
        if (submission.observationInformation) set['observationInformation.createdBy'] = target;
        if (moving) {
          set.observationId = targetObservationId;
          // Renumber only when the target observation already has submissions of this participant
          if (next > 0) {
            next += 1;
            set.submissionNumber = next;
            // Keep the default "Observation <n>" title in step with the new number; custom titles stay
            if (str(submission.title) === `Observation ${submission.submissionNumber}`) set.title = `Observation ${next}`;
            summary.submissionsRenumbered++;
          }
        }
        await observationSubmissions.updateOne({ _id: submission._id }, { $set: set });
        summary.submissionsUpdated++;
      }
    }

    // Source-owned submissions still left here belong to an observation that no longer exists, so the loop never
    // reached them (everything else was handed over above and no longer matches createdBy = source, hence nothing is
    // updated twice). Only the owner changes. Two updates, because observationInformation.createdBy must not be
    // created on submissions that have no observationInformation.
    const orphanFilter = { createdBy: source, tenantId, entityId, entityType };
    const withInfo = await observationSubmissions.updateMany(
      { ...orphanFilter, observationInformation: { $exists: true } },
      { $set: { createdBy: target, 'observationInformation.createdBy': target } }
    );
    const withoutInfo = await observationSubmissions.updateMany(orphanFilter, { $set: { createdBy: target } });
    const modified = (r) => (r && (r.modifiedCount || r.nModified)) || 0;
    summary.submissionsUpdated += modified(withInfo) + modified(withoutInfo);

    // Verification: nothing of this participant may still be owned by the source coach
    summary.remainingWithSource = {
      observations: await observations.countDocuments({ createdBy: source, tenantId, entityType, entities: { $in: variants } }),
      observationSubmissions: await observationSubmissions.countDocuments({ createdBy: source, tenantId, entityId, entityType }),
    };
    return summary;
  }

  /**
   * List of observation submissions
   * @method
   * @name observationSubmissionsDocument
   * @param {Object} [findQuery = "all"] - filtered data.
   * @param {Array} [fields = "all"] - projected data.
   * @param {Array} [sortedData = "all"] - sorted field.
   * @param {Array} [skipFields = "none"] - fields to skip.
   * @returns {Array} - List of observation submissions data.
   */

  static observationSubmissionsDocument(findQuery = 'all', fields = 'all', sortedData = 'all', skipFields = 'none') {
    return new Promise(async (resolve, reject) => {
      try {
        let queryObject = {};

        if (findQuery != 'all') {
          queryObject = findQuery;
        }

        let projection = {};

        if (fields != 'all') {
          fields.forEach((element) => {
            projection[element] = 1;
          });
        }

        if (skipFields != 'none') {
          skipFields.forEach((element) => {
            projection[element] = 0;
          });
        }

        let submissionDocuments; 
        if (sortedData !== 'all') { 
          submissionDocuments = await database.models.observationSubmissions
            .find(queryObject, projection)
            .sort(sortedData)
            .lean();
        } else { 
          submissionDocuments = await database.models.observationSubmissions.find(queryObject, projection).lean();
        }
        return resolve(submissionDocuments);
      } catch (error) {
        
        return reject({
          status: error.status || httpStatusCode.internal_server_error.status,
          message: error.message || httpStatusCode.internal_server_error.message,
          errorObject: error,
        });
      }
    });
  }


     /**
   * Get observation submission details
   * @method
   * @name details
   * @param {String} observationSubmissionId - observation submission id.
   * @returns {JSON} - observation submission details
   */

     static details(observationSubmissionId) {
      return new Promise(async (resolve, reject) => {
          try {

              let observationSubmissionsDocument = await database.models.observationSubmissions.findOne({
                  _id: observationSubmissionId,
                  status: 'completed',
              }).lean();

              if (!observationSubmissionsDocument) {
                  throw messageConstants.apiResponses.SUBMISSION_NOT_FOUND;
              }

              // Adding question metadata to submission
              if ( observationSubmissionsDocument.answers && Object.keys(observationSubmissionsDocument.answers).length > 0 ) {
                try{
                  observationSubmissionsDocument = await questionsHelper.addQuestionMetadataToSubmission(observationSubmissionsDocument);
                }
                catch(error){                  
                  // Log and proceed without metadata to keep report generation resilient
                  console.warn("addQuestionMetadataToSubmission failed:", error?.message || error);
                }
              }

              let solutionDocument = await solutionsQueries.solutionDocuments({
                  _id: observationSubmissionsDocument.solutionId
              }, [ "name","scoringSystem","description","questionSequenceByEcm"]);
  
              if(!solutionDocument.length){
                  throw messageConstants.apiResponses.SOLUTION_NOT_FOUND;
              }
              
              solutionDocument = solutionDocument[0];
              observationSubmissionsDocument['solutionInfo'] = solutionDocument;

              if (observationSubmissionsDocument.programId && observationSubmissionsDocument.programInformation) {      
                observationSubmissionsDocument['programInfo'] = {
                  ...observationSubmissionsDocument.programInformation,
                  _id: observationSubmissionsDocument.programId
                };
              }

              let entityTypeDocumentsAPICall = await entityManagementService.entityTypeDocuments({
                name: observationSubmissionsDocument.entityType,
                tenantId: observationSubmissionsDocument.tenantId,
                orgIds: {$in:['ALL',observationSubmissionsDocument.orgId]}
              });

              if (entityTypeDocumentsAPICall?.success && Array.isArray(entityTypeDocumentsAPICall?.data) && entityTypeDocumentsAPICall.data.length > 0) {
                observationSubmissionsDocument['entityTypeId'] = entityTypeDocumentsAPICall.data[0]._id;
              }

              await this.attachEntityInformationIfExists(observationSubmissionsDocument);
              return resolve(observationSubmissionsDocument);

          } catch (error) {
              return reject({
                  success: false,
                  message: error,
                  data: {}
              });
          }
      })
  }
  /**
   * Push completed observation submission in kafka for reporting.
   * @method
   * @name pushCompletedObservationSubmissionForReporting
   * @param {String} observationSubmissionId - observation submission id.
   * @returns {JSON} - message that observation submission is pushed to kafka.
   */

  static pushCompletedObservationSubmissionForReporting(observationSubmissionId) {
    return new Promise(async (resolve, reject) => {
      try {
        if (observationSubmissionId == '') {
          throw 'No observation submission id found';
        }

        if (typeof observationSubmissionId == 'string') {
          observationSubmissionId = new ObjectId(observationSubmissionId);
        }

        const observationSubmissionsDocument = await this.details(observationSubmissionId);

        if (!observationSubmissionsDocument) {
          throw (
            messageConstants.apiResponses.SUBMISSION_NOT_FOUND +
            ' or ' +
            messageConstants.apiResponses.SUBMISSION_STATUS_NOT_COMPLETE
          );
        }

        if (observationSubmissionsDocument.referenceFrom === messageConstants.common.PROJECT) {
          await this.pushSubmissionToProjectService(
            _.pick(observationSubmissionsDocument, ['project', 'status', '_id', 'completedDate']),
          );
        }

        const kafkaMessage =
          await kafkaClient.pushCompletedObservationSubmissionToKafka(observationSubmissionsDocument);

        if (kafkaMessage.status != 'success') {
          let errorObject = {
            formData: {
              observationSubmissionId: observationSubmissionsDocument._id.toString(),
              message: kafkaMessage.message,
            },
          };
          slackClient.kafkaErrorAlert(errorObject);
        }

        return resolve(kafkaMessage);
      } catch (error) {
        return reject(error);
      }
    });
  }

  /**
   * Push incomplete observation submission for reporting.
   * @method
   * @name pushInCompleteObservationSubmissionForReporting
   * @param {String} observationSubmissionId - observation submission id.
   * @returns {JSON} consists of kafka message whether it is pushed for reporting
   * or not.
   */

  static pushInCompleteObservationSubmissionForReporting(observationSubmissionId) {
    return new Promise(async (resolve, reject) => {
      try {
        if (observationSubmissionId == '') {
          throw 'No observation submission id found';
        }

        if (typeof observationSubmissionId == 'string') {
          observationSubmissionId = new ObjectId(observationSubmissionId);
        }

        let observationSubmissionsDocument = await database.models.observationSubmissions
          .findOne({
            _id: observationSubmissionId,
            status: { $ne: 'completed' },
          })
          .lean();

        

        if (!observationSubmissionsDocument) {
          throw (
            messageConstants.apiResponses.SUBMISSION_NOT_FOUND +
            'or' +
            messageConstants.apiResponses.SUBMISSION_STATUS_NOT_COMPLETE
          );
        }

        if (observationSubmissionsDocument.programId && observationSubmissionsDocument.programInformation) {      
          observationSubmissionsDocument['programInfo'] = {
            ...observationSubmissionsDocument.programInformation,
            _id: observationSubmissionsDocument.programId
          };
        }

        await this.attachEntityInformationIfExists(observationSubmissionsDocument);

        // Adding question metadata to submission
        if ( observationSubmissionsDocument.answers && Object.keys(observationSubmissionsDocument.answers).length > 0 ) {
          try{
            observationSubmissionsDocument = await questionsHelper.addQuestionMetadataToSubmission(observationSubmissionsDocument);
          }
          catch(error){                  
            // Log and proceed without metadata to keep report generation resilient
            console.warn("addQuestionMetadataToSubmission failed:", error?.message || error);
          }
        }

        const kafkaMessage = await kafkaClient.pushInCompleteObservationSubmissionToKafka(observationSubmissionsDocument);

        if (kafkaMessage.status != 'success') {
          let errorObject = {
            formData: {
              observationSubmissionId: observationSubmissionsDocument._id.toString(),
              message: kafkaMessage.message,
            },
          };
          slackClient.kafkaErrorAlert(errorObject);
        }

        return resolve(kafkaMessage);
      } catch (error) {
        return reject(error);
      }
    });
  }

  /**
   * Push observation submission to queue for rating.
   * @method
   * @name pushObservationSubmissionToQueueForRating
   * @param {String} [observationSubmissionId = ""] -observation submission id.
   * @returns {JSON} - message
   */

  static pushObservationSubmissionToQueueForRating(observationSubmissionId = '') {
    return new Promise(async (resolve, reject) => {
      try {
        if (observationSubmissionId == '') {
          throw messageConstants.apiResponses.OBSERVATION_SUBMISSION_ID_NOT_FOUND;
        }

        if (typeof observationSubmissionId !== 'string') {
          observationSubmissionId = observationSubmissionId.toString();
        }

        const kafkaMessage = await kafkaClient.pushObservationSubmissionToKafkaQueueForRating({
          submissionModel: 'observationSubmissions',
          submissionId: observationSubmissionId,
        });

        if (kafkaMessage.status != 'success') {
          let errorObject = {
            formData: {
              submissionId: observationSubmissionId,
              submissionModel: 'observationSubmissions',
              message: kafkaMessage.message,
            },
          };
          slackClient.kafkaErrorAlert(errorObject);
        }

        return resolve(kafkaMessage);
      } catch (error) {
        return reject(error);
      }
    });
  }

  /**
   * Rate submission by id.
   * @method
   * @name rateSubmissionById
   * @param {String} [submissionId = ""] -submission id.
   * @returns {JSON} - message
   */

  static rateSubmissionById(submissionId = '') {
    return new Promise(async (resolve, reject) => {
      let emailRecipients =
        process.env.SUBMISSION_RATING_DEFAULT_EMAIL_RECIPIENTS &&
        process.env.SUBMISSION_RATING_DEFAULT_EMAIL_RECIPIENTS != ''
          ? process.env.SUBMISSION_RATING_DEFAULT_EMAIL_RECIPIENTS
          : '';

      try {
        if (submissionId == '') {
          throw new Error(messageConstants.apiResponses.OBSERVATION_SUBMISSION_ID_NOT_FOUND);
        }

        let submissionDocument = await database.models.observationSubmissions
          .findOne(
            { _id: new ObjectId(submissionId) },
            {
              answers: 1,
              criteria: 1,
              evidencesStatus: 1,
              entityInformation: 1,
              entityProfile: 1,
              solutionExternalId: 1,
              programExternalId: 1,
              scoringSystem: 1,
            },
          )
          .lean();

        if (!submissionDocument._id) {
          throw new Error(messageConstants.apiResponses.OBSERVATION_SUBMISSSION_NOT_FOUND);
        }

        let solutionDocument = await database.models.solutions
          .findOne(
            {
              externalId: submissionDocument.solutionExternalId,
              type: 'observation',
              // scoringSystem : "pointsBasedScoring"
            },
            {
              themes: 1,
              levelToScoreMapping: 1,
              scoringSystem: 1,
              flattenedThemes: 1,
              sendSubmissionRatingEmailsTo: 1,
            },
          )
          .lean();

        if (!solutionDocument) {
          throw new Error(messageConstants.apiResponses.SOLUTION_NOT_FOUND);
        }

        if (solutionDocument.sendSubmissionRatingEmailsTo && solutionDocument.sendSubmissionRatingEmailsTo != '') {
          emailRecipients = solutionDocument.sendSubmissionRatingEmailsTo;
        }

        submissionDocument.submissionCollection = 'observationSubmissions';
        // submissionDocument.scoringSystem = "pointsBasedScoring";

        let allCriteriaInSolution = new Array();
        let allQuestionIdInSolution = new Array();
        let solutionQuestions = new Array();

        allCriteriaInSolution = gen.utils.getCriteriaIds(solutionDocument.themes);

        if (allCriteriaInSolution.length > 0) {
          submissionDocument.themes = solutionDocument.flattenedThemes;

          let allCriteriaDocument = await criteriaHelper.criteriaDocument(
            {
              _id: {
                $in: allCriteriaInSolution,
              },
            },
            ['evidences'],
          );

          allQuestionIdInSolution = gen.utils.getAllQuestionId(allCriteriaDocument);
        }

        if (submissionDocument.scoringSystem == 'pointsBasedScoring') {
          if (allQuestionIdInSolution.length > 0) {
            solutionQuestions = await questionsHelper.questionDocument(
              {
                _id: {
                  $in: allQuestionIdInSolution,
                },
                responseType: {
                  $in: ['radio', 'multiselect', 'slider'],
                },
              },
              ['weightage', 'options', 'sliderOptions', 'responseType'],
            );
          }

          if (solutionQuestions.length > 0) {
            submissionDocument.questionDocuments = {};
            solutionQuestions.forEach((question) => {
              submissionDocument.questionDocuments[question._id.toString()] = {
                _id: question._id,
                weightage: question.weightage,
              };
              let questionMaxScore = 0;
              if (question.options && question.options.length > 0) {
                if (question.responseType != 'multiselect') {
                  questionMaxScore = _.maxBy(question.options, 'score').score;
                }
                question.options.forEach((option) => {
                  if (question.responseType == 'multiselect') {
                    questionMaxScore += option.score;
                  }
                  option.score && option.score > 0
                    ? (submissionDocument.questionDocuments[question._id.toString()][`${option.value}-score`] =
                        option.score)
                    : '';
                });
              }
              if (question.sliderOptions && question.sliderOptions.length > 0) {
                questionMaxScore = _.maxBy(question.sliderOptions, 'score').score;
                submissionDocument.questionDocuments[question._id.toString()].sliderOptions = question.sliderOptions;
              }
              submissionDocument.questionDocuments[question._id.toString()].maxScore =
                typeof questionMaxScore === 'number' ? questionMaxScore : 0;
            });
          }
        }

        let resultingArray = await scoringHelper.rateEntities([submissionDocument], 'singleRateApi');

        if (resultingArray.result.runUpdateQuery) {
          await database.models.observationSubmissions.updateOne(
            {
              _id: new ObjectId(submissionId),
            },
            {
              status: 'completed',
              completedDate: new Date(),
            },
          );
          await this.pushCompletedObservationSubmissionForReporting(submissionId);
          emailClient.pushMailToEmailService(
            emailRecipients,
            messageConstants.apiResponses.OBSERVATION_AUTO_RATING_SUCCESS + ' - ' + submissionId,
            JSON.stringify(resultingArray),
          );
          return resolve(messageConstants.apiResponses.OBSERVATION_RATING);
        } else {
          emailClient.pushMailToEmailService(
            emailRecipients,
            messageConstants.apiResponses.OBSERVATION_AUTO_RATING_FAILED + ' - ' + submissionId,
            JSON.stringify(resultingArray),
          );
          return resolve(messageConstants.apiResponses.OBSERVATION_RATING);
        }
      } catch (error) {
        emailClient.pushMailToEmailService(
          emailRecipients,
          messageConstants.apiResponses.OBSERVATION_AUTO_RATING_FAILED + ' - ' + submissionId,
          error.message,
        );
        return reject(error);
      }
    });
  }

  /**
   * Mark observation submission complete and push to Kafka.
   * @method
   * @name markCompleteAndPushForReporting
   * @param {String} [submissionId = ""] -submission id.
   * @returns {JSON} - message
   */

  static markCompleteAndPushForReporting(submissionId = '') {
    return new Promise(async (resolve, reject) => {
      let emailRecipients =
        process.env.SUBMISSION_RATING_DEFAULT_EMAIL_RECIPIENTS &&
        process.env.SUBMISSION_RATING_DEFAULT_EMAIL_RECIPIENTS != ''
          ? process.env.SUBMISSION_RATING_DEFAULT_EMAIL_RECIPIENTS
          : '';

      try {
        if (submissionId == '') {
          throw new Error(messageConstants.apiResponses.OBSERVATION_SUBMISSION_ID_NOT_FOUND);
        } else if (typeof submissionId !== 'string') {
          submissionId = submissionId.toString();
        }

        let submissionDocument = await database.models.observationSubmissions
          .findOne({ _id: ObjectId(submissionId) }, { _id: 1 })
          .lean();

        if (!submissionDocument._id) {
          throw new Error(messageConstants.apiResponses.OBSERVATION_SUBMISSSION_NOT_FOUND);
        }

        let observationSubmissionUpdated = await database.models.observationSubmissions.updateOne(
          {
            _id: ObjectId(submissionId),
          },
          {
            status: 'completed',
            completedDate: new Date(),
          },
        );

        await this.pushCompletedObservationSubmissionForReporting(submissionId);

        emailClient.pushMailToEmailService(
          emailRecipients,
          'Successfully marked submission ' + submissionId + 'complete and pushed for reporting',
          'NO TEXT AVAILABLE',
        );
        return resolve(messageConstants.apiResponses.OBSERVATION_RATING);
      } catch (error) {
        emailClient.pushMailToEmailService(
          emailRecipients,
          messageConstants.apiResponses.OBSERVATION_AUTO_RATING_FAILED + ' - ' + submissionId,
          error.message,
        );
        return reject(error);
      }
    });
  }

  /**
   * List observation submissions
   * @method
   * @name list
   * @param {String} - entityId
   * @param {String} - observationId
   * @param {Object} - tenantData
   * @param {String} [filterAnswerValue=null] - Optional filter value to search in submission answers
   * @param {Boolean} [getAnswers=false] - When true, include top-level `answers` in projection (e.g. query getAnswers=true)
   * @param {Number} [pageNo=1] - From pagination middleware (same pattern as `solutions`, `entities`, `programs` helpers)
   * @param {Number} [pageSize=100] - From middleware (`limit` query, max 100; default 100)
   * @param {String} [status=null] - Optional submission `status` filter (exact match on document `status`)
   * @returns {Object} - Paginated list: `count` (rows this page), `total` (all matches). No `totalCount` or `pagination` keys (aligned with project-service router).
   */

  static list(
    entityId,
    observationId,
    tenantData,
    filterAnswerValue = null,
    getAnswers = false,
    pageNo = 1,
    pageSize = 100,
    status = null
  ) {
    return new Promise(async (resolve, reject) => {
      try {
        let queryObject = {
          entityId: entityId,
          observationId: observationId,
          tenantId: tenantData.tenantId,
          orgId: tenantData.orgId,
        };

        if (status != null && String(status).trim() !== '') {
          queryObject.status = String(status).trim();
        }

        // filterAnswerValue is applied in JS (nested evidences/answers). That means we cannot use MongoDB
        // skip/limit on the initial find for that case: we need every matching row first, then filter, then paginate.

        let projection = [
          'status',
          'submissionNumber',
          'entityId',
          'entityExternalId',
          'entityType',
          'createdAt',
          'updatedAt',
          'title',
          'completedDate',
          'ratingCompletedAt',
          'observationInformation.name',
          'observationId',
          'scoringSystem',
          'isRubricDriven',
          'criteriaLevelReport',
          'evidencesStatus.name',
          'evidencesStatus.externalId',
          'evidencesStatus.isSubmitted',
          'evidencesStatus.submissions',
          "evidencesStatus.canBeNotApplicable",
          "evidencesStatus.canBeNotAllowed",
          "evidencesStatus.notApplicable"
        ];

        if (getAnswers === true) {
          projection.push('answers');
        }

        // Include evidences field when filtering by answer value
        if (filterAnswerValue != null && String(filterAnswerValue).trim() !== '') {
          projection.push('evidences');
        }

        let result = await this.observationSubmissionsDocument(queryObject, projection, {
          createdAt: -1,
        });

        // Filter by answer value if filterAnswerValue is provided
        if (filterAnswerValue != null && String(filterAnswerValue).trim() !== '') {
          const filterValue = String(filterAnswerValue).trim().toLowerCase();

          // Helper function to recursively search for value in nested object/array
          const deepSearchInAnswers = (obj, searchValue) => {
            if (obj == null) return false;

            // If object, recursively search all properties
            if (typeof obj === 'object') {
              if (Array.isArray(obj)) {
                // If array, check each element
                return obj.some(item => deepSearchInAnswers(item, searchValue));
              } else {
                // If object, check all values
                return Object.values(obj).some(value => deepSearchInAnswers(value, searchValue));
              }
            }

            // If primitive value, check if it contains search value (case-insensitive)
            const stringValue = String(obj).toLowerCase();
            return stringValue.includes(searchValue);
          };

          // Filter submissions where filterValue exists in evidences structure
          result = result.filter(submission => {
            if (!submission.evidences || typeof submission.evidences !== 'object') {
              return false;
            }

            // Search through all evidences
            return Object.values(submission.evidences).some(evidence => {
              if (!evidence || !evidence.submissions || !Array.isArray(evidence.submissions)) {
                return false;
              }

              // Search through all submissions in this evidence
              return evidence.submissions.some(sub => {
                if (!sub || !sub.answers || typeof sub.answers !== 'object') {
                  return false;
                }

                // Search through all answers
                return deepSearchInAnswers(sub.answers, filterValue);
              });
            });
          });
        }

        if (!result.length > 0) {
          return resolve({
            status: httpStatusCode.ok.status,
            message: messageConstants.apiResponses.SUBMISSION_NOT_FOUND,
            result: [],
            total: 0,
          });
        }

        result = result.map((resultedData) => {
          resultedData.observationName =
            resultedData.observationInformation && resultedData.observationInformation.name
              ? resultedData.observationInformation.name
              : '';

          resultedData.submissionDate = resultedData.completedDate ? resultedData.completedDate : '';
          resultedData.ratingCompletedAt = resultedData.ratingCompletedAt ? resultedData.ratingCompletedAt : '';

          resultedData.evidencesStatus = resultedData.evidencesStatus.map((evidence) => {
            let evidenceStatus = {
              name: evidence.name,
              code: evidence.externalId,
              status: messageConstants.common.SUBMISSION_STATUS_COMPLETED,
              canBeNotApplicable : evidence.canBeNotApplicable,
              canBeNotAllowed : evidence.canBeNotAllowed,
              notApplicable : evidence.notApplicable
            };

            if (!evidence.isSubmitted) {
              evidenceStatus['status'] =
                evidence.submissions.length > 0
                  ? messageConstants.common.DRAFT
                  : messageConstants.common.SUBMISSION_STATUS_NOT_STARTED;
            }

            return evidenceStatus;
          });

          delete resultedData.observationInformation;
          // Remove evidences field if it exists (it was only used for filtering)
          if (resultedData.evidences !== undefined) {
            delete resultedData.evidences;
          }
          return _.omit(resultedData, ['completedDate']);
        });

        const totalMatching = result.length;
        const start = (pageNo - 1) * pageSize;
        const pageResult = result.slice(start, start + pageSize);

        return resolve({
          message: messageConstants.apiResponses.OBSERVATION_SUBMISSIONS_LIST_FETCHED,
          result: pageResult,
          total: totalMatching,
        });
      } catch (error) {
        return reject(error);
      }
    });
  }

  /**
   * Check if observation submission is allowed.
   * @method
   * @name isAllowed
   * @param {String} submissionId - observation submissionId
   * @param {String} evidenceId - evidence id
   * @param {String} userId - logged in userId
   * @param {Object} tenantData - tenant data
   * @returns {Json} - submission allowed or not.
   */

  static isAllowed(submissionId = '', evidenceId = '', userId = '',tenantData) {
    return new Promise(async (resolve, reject) => {
      try {
        if (submissionId == '') {
          throw new Error(messageConstants.apiResponses.OBSERVATION_SUBMISSION_ID_REQUIRED);
        }

        if (evidenceId == '') {
          throw new Error(messageConstants.apiResponses.EVIDENCE_ID_REQUIRED);
        }

        if (userId == '') {
          throw new Error(messageConstants.apiResponses.USER_ID_REQUIRED_CHECK);
        }

        let result = {
          allowed: true,
        };

        let submissionDocument = await this.observationSubmissionsDocument(
          {
            _id: submissionId,
            evidencesStatus: { $elemMatch: { externalId: evidenceId } },
            tenantId: tenantData.tenantId,
            orgId: tenantData.orgId,
          },
          ['evidencesStatus.$'],
        );

        if (!submissionDocument.length) {
          throw new Error(messageConstants.apiResponses.SUBMISSION_NOT_FOUND);
        }

        if (
          submissionDocument[0].evidencesStatus[0].isSubmitted &&
          submissionDocument[0].evidencesStatus[0].isSubmitted == true
        ) {
          submissionDocument[0].evidencesStatus[0].submissions.forEach((submission) => {
            if (submission.submittedBy == userId) {
              result.allowed = false;
            }
          });
        }

        return resolve({
          success: true,
          message: messageConstants.apiResponses.OBSERVATION_SUBMISSION_CHECK,
          data: result,
        });
      } catch (error) {
        return resolve({
          success: false,
          message: error.message,
          data: false,
        });
      }
    });
  }

  /**
   * Get observation submission status.
   * @method
   * @name status
   * @param {String} submissionId - observation submissionId
   * @returns {Json} - submission status.
   */

  static status(submissionId = '') {
    return new Promise(async (resolve, reject) => {
      try {
        if (submissionId == '') {
          throw new Error(messageConstants.apiResponses.OBSERVATION_SUBMISSION_ID_REQUIRED);
        }

        let submissionDocument = await this.observationSubmissionsDocument({ _id: submissionId }, ['status']);

        if (!submissionDocument.length) {
          throw new Error(messageConstants.apiResponses.SUBMISSION_NOT_FOUND);
        }

        return resolve({
          success: true,
          message: messageConstants.apiResponses.OBSERVATION_SUBMISSION_STATUS_FETCHED,
          data: {
            status: submissionDocument[0].status,
          },
        });
      } catch (error) {
        return resolve({
          success: false,
          message: error.message,
          data: false,
        });
      }
    });
  }
  /**
   * Push observation submission to improvement service.
   * @method
   * @name pushSubmissionToProjectService
   * @param {Object} observationSubmissionDocument - observation submission document.
   * @returns {JSON} consists of kafka message whether it is pushed for reporting
   * or not.
   */

  static pushSubmissionToProjectService(observationSubmissionDocument) {
    return new Promise(async (resolve, reject) => {
      try {
        let observationSubmissionData = {
          taskId: observationSubmissionDocument.project.taskId,
          projectId: observationSubmissionDocument.project._id,
          _id: observationSubmissionDocument._id,
          status: observationSubmissionDocument.status,
        };
  
        if (observationSubmissionDocument.completedDate) {
          observationSubmissionData["submissionDate"] =
            observationSubmissionDocument.completedDate;
        }
        let pushSubmissionToProject;
        if (
          process.env.SUBMISSION_UPDATE_KAFKA_PUSH_ON_OFF === "ON" &&
          process.env.IMPROVEMENT_PROJECT_SUBMISSION_TOPIC
        ) {

          pushSubmissionToProject = await kafkaClient.pushSubmissionToProjectService(
            observationSubmissionData
          );
  
          if (pushSubmissionToProject.status != messageConstants.common.SUCCESS) {
            throw new Error(
              `Failed to push submission to project. Submission ID: ${observationSubmissionDocument._id.toString()}, Message: ${pushSubmissionToProject.message}`
            );
          }
        } else {
          pushSubmissionToProject = await projectService.pushSubmissionToTask(
            observationSubmissionDocument.project._id,
            observationSubmissionDocument.project.taskId,
            observationSubmissionData
          );
          if (!pushSubmissionToProject.success) {
            throw {
              status: httpStatusCode.bad_request.status,
              message : messageConstants.apiResponses.PUSH_SUBMISSION_FAILED
            };
          }
        }
  
        return resolve(pushSubmissionToProject);
      } catch (error) {
        return reject(error);
      }
    });
  }
  

  /**
   * Disable Observation Submission Based on Solution Id
   * @method
   * @name disable
   * @param {String} submissionId - observation submissionId
   * @returns {Json} - submission status.
   */

  static disable(solutionId = '') {
    return new Promise(async (resolve, reject) => {
      try {
        if (solutionId == '') {
          throw new Error(messageConstants.apiResponses.SOLUTION_ID_REQUIRED);
        }

        let submissionDocument = await this.observationSubmissionsDocument(
          {
            solutionId: ObjectId(solutionId),
          },
          ['observationId'],
        );

        if (!submissionDocument.length > 0) {
          throw new Error(messageConstants.apiResponses.SUBMISSION_NOT_FOUND);
        }

        let observationId = [];
        observationId = submissionDocument.map((submission) => submission.observationId);

        if (observationId && observationId.length > 0) {
          let removeObservation = await database.models.observations
            .updateMany(
              {
                _id: { $in: observationId },
              },
              {
                $set: { status: messageConstants.common.INACTIVE_STATUS },
              },
            )
            .lean();
        }

        let updateSubmissionDocument = await database.models.observationSubmissions
          .updateMany(
            {
              solutionId: ObjectId(solutionId),
            },
            {
              $set: { status: messageConstants.common.INACTIVE_STATUS },
            },
          )
          .lean();

        if (!updateSubmissionDocument || updateSubmissionDocument.nModified < 1) {
          throw new Error(messageConstants.apiResponses.SUBMISSION_NOT_FOUND);
        }

        return resolve({
          success: true,
          message: messageConstants.apiResponses.OBSERVATION_SUBMISSION_DiSABLED,
          data: false,
        });
      } catch (error) {
        return resolve({
          success: false,
          message: error.message,
          data: false,
        });
      }
    });
  }

  /**
   * Delete Observation submissions.
   * @method
   * @name delete
   * @param {String} submissionId -observation submissions id.
   * @param {String} userId - logged in user id.
   * @param {Object} tenantData - tenantData information
   * @returns {JSON} - message that observation submission is deleted.
   */

  static delete(submissionId, userId,tenantData) {
    return new Promise(async (resolve, reject) => {
      try {
        let message = messageConstants.apiResponses.OBSERVATION_SUBMISSION_DELETED;

        let submissionDocument = await database.models.observationSubmissions.deleteOne({
          _id: submissionId,
          status: { $in: ['started', 'draft'] },
          createdBy: userId,
          tenantId: tenantData.tenantId,
          orgId: tenantData.orgId,
        });

        // Check if a document was deleted
        if (!submissionDocument.deletedCount > 0) {
          throw {message:messageConstants.apiResponses.SUBMISSION_NOT_FOUND};
        }

        let response = {
          message: message,
        };

        return resolve(response);
      } catch (error) {
        return reject({
          status: error.status || httpStatusCode.internal_server_error.status,
          message: error.message || httpStatusCode.internal_server_error.message,
          errorObject: error,
        });
      }
    });
  }

  /**
   * Set Observation Submission Title.
   * @method
   * @name title
   * @param {String} submissionId -observation submissions id.
   * @param {String} userId - logged in user id.
   * @param {String} title - submission title.
   * @param {Object} tenantData - tenantData information
   * @returns {JSON} - message that observation submission title is set.
   */

  static setTitle(submissionId, userId, title,tenantData) {
    return new Promise(async (resolve, reject) => {
      try {
        let message = messageConstants.apiResponses.OBSERVATION_SUBMISSION_UPDATED;

        let submissionDocument = await database.models.observationSubmissions.findOneAndUpdate(
          {
            _id: submissionId,
            createdBy: userId,
            tenantId: tenantData.tenantId,
            orgId: tenantData.orgId,
          },
          {
            $set: {
              title: title,
            },
          },
          {
            projection: {
              _id: 1,
            },
          },
        );

        if (!submissionDocument || !submissionDocument._id) {
          throw messageConstants.apiResponses.SUBMISSION_NOT_FOUND;
        }

        let response = {
          message: message,
        };

        return resolve(response);
      } catch (error) {
        return reject({
          status: error.status || httpStatusCode.internal_server_error.status,
          message: error.message || httpStatusCode.internal_server_error.message,
          errorObject: error,
        });
      }
    });
  }

  /**
   * Get observation submission solutions.
   * @method
   * @name solutionList
   * @param {String} userId - logged in userId
   * @param {String} pageSize - page size
   * @param {String} pageNo - page number
   * @param {String} search - search key
   * @param {Object} tenantData - tenantData information
   * @returns {Json} - returns solutions, entityTypes.
   */

  static solutionList(bodyData, userId = '', entityType = '', pageSize, pageNo,tenantData) {
    return new Promise(async (resolve, reject) => {
      try {
        if (userId == '') {
          throw new Error(messageConstants.apiResponses.USER_ID_REQUIRED_CHECK);
        }

        let result = {};
        // Search for user roles
        let userRoleFilterArray = new Array;
        //  bodyData.role.split(",").forEach((eachRole) => {
        //  userRoleFilterArray.push(new RegExp(eachRole))
        // })

        
        let query = {
          createdBy: userId,
          deleted: false,
          status: messageConstants.common.SUBMISSION_STATUS_COMPLETED,
        //   "userRoleInformation.role" : {
        //     $exists : userRoleFilterArray
        // }
        };

        if (pageNo == 1) {
          let submissions = await this.observationSubmissionsDocument(query, ['entityType']);
          if (submissions.length == 0) {
            return resolve({
              success: true,
              message: messageConstants.apiResponses.SOLUTION_NOT_FOUND,
              data: {
                entityType: [],
                data: [],
                count: 0,
              },
            });
          }

          let entityTypes = [];
          submissions.forEach((submission) => {
            if (!entityTypes.includes(submission.entityType)) {
              entityTypes.push(submission.entityType);
            }
          });

          result.entityType = entityTypes;
        }

        if (entityType !== '') {
          query['entityType'] = entityType;
        }

        let matchQuery = {
          $match: query,
        };

        let aggregateData = [];
        aggregateData.push(matchQuery);

        aggregateData.push(
          {
            $group: {
              _id: '$solutionId',
            },
          },
          { $sort: { createdAt: -1, _id: -1 } },
          {
            $facet: {
              totalCount: [{ $count: 'count' }],
              data: [{ $skip: pageSize * (pageNo - 1) }, { $limit: pageSize }],
            },
          },
          {
            $project: {
              data: 1,
              count: {
                $arrayElemAt: ['$totalCount.count', 0],
              },
            },
          },
        );

        let observationSubmissions = await database.models.observationSubmissions.aggregate(aggregateData);

        if (observationSubmissions.length == 0 || observationSubmissions[0].data.length == 0) {
          return resolve({
            success: true,
            message: messageConstants.apiResponses.SOLUTION_NOT_FOUND,
            data: {
              data: observationSubmissions[0].data,
              count: observationSubmissions[0].count ? observationSubmissions[0].count : 0,
            },
          });
        }

        let solutionIds = [];

        observationSubmissions[0].data.forEach((submission) => {
          solutionIds.push(submission._id);
        });

        query['solutionId'] = { $in: solutionIds };

        
        let submissions = await this.observationSubmissionsDocument(
          _.omit(query, ['userRoleInformation.role']),
          [
            'solutionId',
            'programId',
            'observationId',
            'entityId',
            'scoringSystem',
            'isRubricDriven',
            'entityType',
            'criteriaLevelReport',
            'completedDate',
          ],
          { completedDate: -1 },
        );

        let submissionDocuments = _.groupBy(submissions, 'solutionId');

        let entityIds = [];
        result.count = observationSubmissions[0].count;

        submissions.forEach((submission) => {
          entityIds.push(submission.entityId);
        });

        let entitiesData;
        if (validateEntities == 'ON') { 

        let entitiesDetails = await entityManagementService.entityDocuments(
          {
            _id: { $in: entityIds },
            tenantId: tenantData.tenantId,
            orgIds: {$in:['ALL',tenantData.orgId ]}
          },
          ['metaInformation.externalId', 'metaInformation.name'],
        );

        if(!entitiesDetails.success){
          throw new Error(messageConstants.apiResponses.ENTITY_SERVICE_DOWN)
        }
      
         entitiesData = entitiesDetails.data;
      }else {
        entitiesData = entityIds.map((id)=>{
          return {
            _id:id
          }
        });

      }
        if (!entitiesData.length > 0) {
          throw {
            message: messageConstants.apiResponses.ENTITIES_NOT_FOUND,
          };
        }

        let entities = {};

        for (let pointerToEntities = 0; pointerToEntities < entitiesData.length; pointerToEntities++) {
          let currentEntities = entitiesData[pointerToEntities];

          let entity = {
            _id: currentEntities._id,
            externalId: currentEntities.metaInformation?.externalId,
            name: currentEntities.metaInformation?.name,
          };

          entities[currentEntities._id] = entity;
        }

        let solutionDocuments = await solutionsQueries.solutionDocuments(
          {
            _id: { $in: solutionIds },
          },
          ['name', 'programName', 'allowMultipleAssessemts'],
        );

        let solutionMap = {};
        solutionDocuments.forEach((solution) => {
          solutionMap[solution._id] = solution;
        });

        result.data = [];

        Object.keys(submissionDocuments).forEach((solution) => {
          let solutionObject = submissionDocuments[solution][0];

          solutionObject.entities = [];

          submissionDocuments[solution].forEach((singleSubmission) => {
            let findEntities = solutionObject.entities.findIndex(
              (entity) => entity._id.toString() === singleSubmission.entityId.toString(),
            );

            if (findEntities < 0) {
              if (entities[singleSubmission.entityId]) {
                solutionObject.entities.push(entities[singleSubmission.entityId]);
              }
            }

            if (new Date(singleSubmission.completedDate) > new Date(solutionObject.completedDate)) {
              solutionObject.completedDate = singleSubmission.completedDate;
            }

            if (solutionMap[singleSubmission.solutionId]) {
              solutionObject.programName = solutionMap[singleSubmission.solutionId]['programName'];
              solutionObject.name = solutionMap[singleSubmission.solutionId]['name'];
              solutionObject.allowMultipleAssessemts =
                solutionMap[singleSubmission.solutionId]['allowMultipleAssessemts'];
            }
          });

          delete solutionObject.entityId;
          delete solutionObject._id;
          result.data.push(solutionObject);
        });

        return resolve({
          success: true,
          message: messageConstants.apiResponses.SOLUTION_FETCHED,
          data: result,
        });
      } catch (error) {
        return resolve({
          success: false,
          message: error.message,
          data: false,
        });
      }
    });
  }

      /**
   * Convert Questions To Answer format.
   * @method
   * @name convertToECMNAQuestionFormat
   * @param {Object} question - Question Data
   * @returns {JSON} - formatted answer array.
   */

   static convertToECMNAQuestionFormat(evidenceMethod, questionData) {
        return new Promise(async (resolve, reject) => {
    
          try {

            if(!questionData){
                throw new Error(messageConstants.apiResponses.CRITERIA_QUESTIONS_COULD_NOT_BE_FOUND);
            }

            let formatQuestion = {};
            let qId = questionData._id;

            formatQuestion[ qId ] = {
                qid : qId,
                remarks : "",
                fileName : [],
                notApplicable: true,
                startTime : Date.now(),
                endTime : Date.now(),
                payload : {
                    question : questionData.question,
                    labels : [],
                    responseType : questionData.responseType
                },
                criteriaId : questionData.criteriaId,
                responseType : questionData.responseType,
                evidenceMethod : evidenceMethod,
                rubricLevel : questionData.rubricLevel
            };

            if(questionData.responseType != "matrix"){
                formatQuestion[ qId ].value =  "";
            }else{
                formatQuestion[ qId ].value = [];
            }

            return resolve(formatQuestion);
    
          } catch (error) {
            return reject({
              status: error.status || httpStatusCode.internal_server_error.status,
              message: error.message || httpStatusCode.internal_server_error.message,
              errorObject: error
            });
          }
    
        })
    } 
      /**
   * Mark Observation Submission NotApplicable.
   * @method
   * @name addAnswersMarkedAsNA
   * @param {String} submissionId -observation submissions id.
   * @param {String} userId - logged in user id.
   * @param {Object} evidence - Body Data
   * @returns {JSON} - message that observation submission are set as NotApplicable.
   */

      static addAnswersMarkedAsNA(submissionId,userId, evidenceId, remarks = "") {
        return new Promise(async (resolve, reject) => {
    
          try {

            let formattedEvidence = {};

            let submissionDocument = await this.observationSubmissionsDocument
            (
                { "_id": submissionId,
                  "evidencesStatus": {"$elemMatch": {externalId: evidenceId, 
                                                    canBeNotApplicable: true}}
                },
                [
                    "evidencesStatus.$",
                    "solutionId"
                ]
            );

            if (!submissionDocument.length) {
                throw new Error(messageConstants.apiResponses.SUBMISSION_NOT_FOUND)
            }

            submissionDocument = submissionDocument[0];

            if(submissionDocument.evidencesStatus[0].notApplicable){
                throw new Error(evidenceId + messageConstants.apiResponses.EVIDENCE_ALREADY_MARKED_AS_NOT_APPLICABLE)
            }

            let projectionFields = [
              "themes",
              "evidenceMethods"
            ];

            let solutionDocument = await solutionsQueries.solutionDocuments({
                _id: submissionDocument.solutionId
            }, projectionFields);

            if(!solutionDocument.length){
                throw new Error(messageConstants.apiResponses.SOLUTION_NOT_FOUND);
            }
            
            solutionDocument = solutionDocument[0];
            let criteriasIdArray = gen.utils.getCriteriaIds(solutionDocument.themes);
            if(!criteriasIdArray){
                throw new Error(messageConstants.apiResponses.CRITERIA_QUESTIONS_COULD_NOT_BE_FOUND);
            }

            let questionsArray = await criteriaQuestionHelper.getCriteriaQuestions(criteriasIdArray,evidenceId);

            let answersArray = {};
            if(questionsArray && questionsArray.length > 0){

                await Promise.all(questionsArray.map( async eachQuestion => {
                    let answer  = await this.convertToECMNAQuestionFormat(evidenceId, eachQuestion);
                    answersArray = Object.assign(answersArray, answer);
                }))
            }

            if(!answersArray){
                throw new Error(messageConstants.apiResponses.CRITERIA_QUESTIONS_COULD_NOT_BE_FOUND);
            }

            formattedEvidence.evidences = {
                externalId : evidenceId,
                answers : answersArray,
                startTime : Date.now(),
                endTime : Date.now(),
                notApplicable : true,
                remarks : remarks
            }

            let response = {
                success: true,
                message: messageConstants.apiResponses.OBSERVATION_SUBMISSION_CHECK,
                result: formattedEvidence
            };
    
            return resolve(response);
    
          } catch (error) {
            return reject({
              status: error.status || httpStatusCode.internal_server_error.status,
              message: error.message || httpStatusCode.internal_server_error.message,
              errorObject: error
            });
          }
    
        })
    }
    
    /**
    * Update observations submission
     * @method
     * @name updateMany
     * @param {Object} query 
     * @param {Object} update 
     * @param {Object} options 
     * @returns {JSON} - update observations submission.
    */
    static updateMany(query, update, options={}) {
        return new Promise(async (resolve, reject) => {
            try {

                let observationSubmissionUpdate = await database.models.observationSubmissions.updateMany(
                    query, 
                    update,
                    options
                );
                return resolve(observationSubmissionUpdate)
            } catch (error) {
                return reject(error);
            }
        })
    }
  /**
   * Adds parent entity info to the project if an entityIdentifier exists in projectsInfo.
   * @method
   * @name attachEntityInformationIfExists
   * @param {Object} observationSubmissionsDocument - observationSubmissionsDocument object with optional entity info.
   * @returns {Promise<void>} - attaches parent entity information if it exists to projectsInfo variable
   */
  static async attachEntityInformationIfExists(observationSubmissionsDocument) {
    try {
      if (observationSubmissionsDocument?.entityInformation?.externalId) {
        let entityDetailResponse = await entityManagementService.findEntityDetails(
          observationSubmissionsDocument.tenantId,
          observationSubmissionsDocument.entityInformation.externalId
        );
        if (entityDetailResponse?.success && entityDetailResponse.data?.length > 0) {
          observationSubmissionsDocument.entityInformation.parentInformation =
            entityDetailResponse.data[0].parentInformation;
        }
        // Set entityId, entityType, and typeId if they exist in the document, to inside entity information for data team
        if (observationSubmissionsDocument.entityId) {
          observationSubmissionsDocument.entityInformation._id = observationSubmissionsDocument.entityId;
        }
        if (observationSubmissionsDocument.entityType) {
          observationSubmissionsDocument.entityInformation.type = observationSubmissionsDocument.entityType;
        }
        if (observationSubmissionsDocument.entityTypeId) {
          observationSubmissionsDocument.entityInformation.typeId = observationSubmissionsDocument.entityTypeId;
        }
      }
    } catch (err) {}
  }
};