module.exports = (req) => {
  let observationSubmissionValidator = {
    reassignSubmissionCreator: function () {
      req.checkBody('entityId').exists().notEmpty().withMessage('required entityId (participant id)');
      req.checkBody('entityType').exists().notEmpty().withMessage('required entityType');
      req.checkBody('sourceId').exists().notEmpty().withMessage('required sourceId');
      req.checkBody('targetId').exists().notEmpty().withMessage('required targetId');
      req.checkBody('tenantId').exists().notEmpty().withMessage('required tenantId');
    },

    isAllowed: function () {
      req.checkParams('_id').exists().withMessage('required observation submission id');
      req.checkQuery('evidenceId').exists().withMessage('required evidenceId');
    },

    makePdf: function () {
      req.checkParams('_id').exists().withMessage('required observation submission id');
    },

    create: function () {
      req.checkParams('_id').exists().withMessage('required observation id');
      req.checkQuery('entityId').exists().withMessage('required entity id');
    },

    title: function () {
      req.checkBody('title').exists().notEmpty().withMessage('required observation submission title');
    },

    pushCompletedObservationSubmissionForReporting: function () {
      req.checkParams('_id').exists().withMessage('required submission id');
    },

    pushIncompleteObservationSubmissionForReporting: function () {
      req.checkParams('_id').exists().withMessage('required submission id');
    },

    list: function () {
      req
        .checkParams('_id')
        .exists()
        .withMessage('required observation id')
        .isMongoId()
        .withMessage('Invalid observation id');
      req
        .checkQuery('entityId')
        .exists()
        .withMessage('required entity id')

      if (req.query.status != null && String(req.query.status).trim() !== '') {
        req
          .checkQuery('status')
          .trim()
          .notEmpty()
          .withMessage('status cannot be empty');
      }
    },

    status: function () {
      req
        .checkParams('_id')
        .exists()
        .withMessage('required submission id')
        .isMongoId()
        .withMessage('Invalid submission id');
    },
    update: function () {
      req.checkParams('_id').exists().withMessage('required observation submission id');
    }
  };

  if (observationSubmissionValidator[req.params.method]) observationSubmissionValidator[req.params.method]();
};